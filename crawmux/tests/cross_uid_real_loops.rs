//! §13/§18 — the **definitive** cross-uid HARD release gate, driving the REAL production
//! accept loops (not a stand-in listener + a direct `reject_foreign_peer` call).
//!
//! A real second OS uid (`nobody`) connects to each of the three live sockets served by an
//! actual public accept loop, and must be refused fail-closed:
//!   - the Coordinator loop (`coord.sock`) — `crawmux_coord::serve_accept_loop`
//!   - the ViewerHub loop (`VIEWER_HOST`)   — `crawmux_host::viewer_hub::ViewerHub::serve`
//!   - the STATUS loop (`<id>.status.sock`) — `crawmux_host::status_listener::serve_status`
//!
//! This closes the one gap the unit-level `crawmux-proto/tests/cross_uid_gate.rs` + the
//! per-crate gate-seam tests leave open: those prove the shared `reject_foreign_peer`
//! rejects a foreign uid and that each `_with_gate` loop calls-and-drops on its gate, but
//! not that the **public wrapper** binds the *real* gate — a wrapper mutated to pass a
//! no-op gate would slip past them. Here the real public loop runs the real gate against a
//! real uid, so such a mutation makes `nobody` get served and the test fails. Each socket
//! also has a **same-uid positive control** proving the loop actually serves (so "rejected"
//! is never a false positive from a broken loop).
//!
//! `#[ignore]`d — it needs a privileged runner (passwordless `sudo`, a second account such
//! as `nobody`, and `python3`):
//!
//! ```text
//! cargo test -p crawmux --test cross_uid_real_loops -- --ignored --nocapture
//! ```
#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crawmux_core::config::Config;
use crawmux_core::hook::{HookEvent, StatusToken};
use crawmux_core::ids::InstanceId;
use crawmux_core::screen::ScreenSnapshot;
use crawmux_proto::hello::Hello;
use crawmux_proto::status::encode_status_frame;
use crawmux_proto::{ChannelId, CodecId};

const FOREIGN_USER: &str = "nobody";

// --- privileged-runner helpers ----------------------------------------------

fn have_passwordless_sudo() -> bool {
    std::process::Command::new("sudo")
        .args(["-n", "true"])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}

fn foreign_uid() -> u32 {
    let out = std::process::Command::new("id")
        .args(["-u", FOREIGN_USER])
        .output()
        .expect("run `id -u nobody`");
    assert!(
        out.status.success(),
        "`id -u {FOREIGN_USER}` failed — no such account?"
    );
    String::from_utf8_lossy(&out.stdout)
        .trim()
        .parse()
        .expect("parse nobody uid")
}

fn python3_path() -> String {
    let out = std::process::Command::new("sh")
        .args(["-c", "command -v python3"])
        .output()
        .expect("locate python3");
    let p = String::from_utf8_lossy(&out.stdout).trim().to_string();
    assert!(
        !p.is_empty(),
        "python3 not found — required by the cross-uid gate"
    );
    p
}

/// Assert the privileged preconditions (panicking loudly since the test is `#[ignore]`d and
/// opt-in) and return the `python3` path.
fn require_privileged() -> String {
    assert!(
        have_passwordless_sudo(),
        "this gate needs passwordless `sudo -n` (a privileged CI/security runner)"
    );
    let foreign = foreign_uid();
    // SAFETY: `geteuid` is always-safe (no args, no side effects); libc is a dev-dependency.
    let me = unsafe { libc::geteuid() };
    assert_ne!(
        me, foreign,
        "the gate must run as a normal (non-{FOREIGN_USER}) uid"
    );
    python3_path()
}

struct DirGuard(PathBuf);
impl Drop for DirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A unique world-traversable dir under the classic 1777 `/tmp` (see the reasoning in
/// `crawmux-proto/tests/cross_uid_gate.rs`: `env::temp_dir()`/`$TMPDIR` may be a 0700
/// per-user dir `nobody` cannot traverse).
fn world_traversable_dir() -> DirGuard {
    let root = Path::new("/tmp");
    for anc in root.ancestors() {
        let mode = std::fs::metadata(anc).unwrap().permissions().mode();
        assert!(
            mode & 0o001 != 0,
            "temp root not world-traversable: {} is mode {:o}",
            anc.display(),
            mode & 0o7777
        );
    }
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let dir = root.join(format!(
        "crawmux-xuid-loops-{}-{}",
        std::process::id(),
        nanos
    ));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
    DirGuard(dir)
}

/// Bind a world-connectable listener (0777 socket) so `nobody` can reach it — the point of
/// the gate is that even a reachable socket refuses a foreign uid.
fn bind_world_connectable(sock: &Path) -> tokio::net::UnixListener {
    let std_l = std::os::unix::net::UnixListener::bind(sock).unwrap();
    std::fs::set_permissions(sock, std::fs::Permissions::from_mode(0o777)).unwrap();
    std_l.set_nonblocking(true).unwrap();
    tokio::net::UnixListener::from_std(std_l).unwrap()
}

fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// The `nobody` probe. Exit codes: **5** = could NOT connect (socket unreachable — a
/// reachability/test bug, NOT a peer-cred rejection, so the caller fails loudly rather than
/// mistaking it for "rejected"); **0** = connected but got no reply (EOF/dropped = rejected);
/// **7** = connected and got a reply (served). Splitting the connect out is what makes each
/// socket's negative independently non-vacuous: a real rejection (exit 0) proves `nobody`
/// *reached* the socket and was refused at the peer-cred layer. On a rejected peer `sendall`
/// may raise BrokenPipe and `recv` returns b'' — both leave `data` empty → exit 0.
// NB: built with `concat!` (not `\`-line-continuation, which strips the leading whitespace
// Python needs for its `try:` block indentation).
const PROBE_SCRIPT: &str = concat!(
    "import socket,sys,binascii\n",
    "s=socket.socket(socket.AF_UNIX,socket.SOCK_STREAM); s.settimeout(3)\n",
    "try:\n",
    " s.connect(sys.argv[1])\n",
    "except Exception:\n",
    " sys.exit(5)\n",
    "data=b''\n",
    "try:\n",
    " p=binascii.unhexlify(sys.argv[2]) if len(sys.argv)>2 else b''\n",
    " if p: s.sendall(p)\n",
    " data=s.recv(64); s.close()\n",
    "except Exception: pass\n",
    "sys.exit(0 if not data else 7)\n",
);

/// Connect to `sock` **as `nobody`**, send `payload`, and return whether the peer was
/// rejected (no reply). Runs the `sudo` child on a blocking thread so the accept loop keeps
/// being polled concurrently (a foreground blocking call would starve a current-thread
/// runtime and the loop would never accept the connection).
async fn nobody_is_rejected(py: &str, sock: &Path, payload: &[u8]) -> bool {
    let py = py.to_string();
    let sock_owned = sock.to_path_buf();
    let payload_hex = hex(payload);
    let status = tokio::task::spawn_blocking(move || {
        std::process::Command::new("sudo")
            .args(["-n", "-u", FOREIGN_USER, &py, "-c", PROBE_SCRIPT])
            .arg(&sock_owned)
            .arg(&payload_hex)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .status()
            .expect("spawn `sudo -u nobody python3`")
    })
    .await
    .expect("join the sudo task");
    // exit 5 → could not connect (unreachable socket — a test/reachability bug, NOT a
    // rejection, so fail loudly); 0 → rejected (no bytes back); 7 → served (got a HelloAck).
    assert_ne!(
        status.code(),
        Some(5),
        "the nobody probe could not connect to {sock:?} — the socket was unreachable (test bug), \
         which must NOT be mistaken for a peer-cred rejection"
    );
    assert!(
        status.code() == Some(0) || status.code() == Some(7),
        "the nobody probe exited unexpectedly: {status:?}"
    );
    status.code() == Some(0)
}

/// Same-uid positive control for a `Hello`-based loop: connect, send the `Hello` prelude,
/// return whether a (HelloAck) response came back.
async fn same_uid_hello_served(sock: &Path, channel: ChannelId) -> bool {
    let mut s = tokio::net::UnixStream::connect(sock).await.unwrap();
    s.write_all(&Hello::new(channel, CodecId::Postcard).encode())
        .await
        .unwrap();
    let mut buf = [0u8; 8];
    matches!(
        tokio::time::timeout(Duration::from_secs(2), s.read(&mut buf)).await,
        Ok(Ok(n)) if n > 0
    )
}

fn sample_hook_event() -> HookEvent {
    HookEvent {
        instance_id: InstanceId::parse("ABCDEFGH").unwrap(),
        token: StatusToken::new("cross-uid-real-loop"),
        session_id: None,
        event_name: "Stop".into(),
        subtype: None,
        detail: None,
        ts: 0,
        tool_name: None,
    }
}

fn min_snapshot() -> ScreenSnapshot {
    use crawmux_core::grid::{Cell, CellWidth, Color, Cursor, CursorShape, Rgb};
    let cell = Cell {
        glyph: " ".into(),
        fg: Color::Default,
        bg: Color::Default,
        attrs: Default::default(),
        width: CellWidth::Single,
    };
    ScreenSnapshot {
        cols: 2,
        rows: 1,
        cells: vec![cell.clone(), cell],
        cursor: Cursor {
            row: 0,
            col: 0,
            shape: CursorShape::Block,
            visible: true,
        },
        default_fg: Rgb::new(0xcc, 0xcc, 0xcc),
        default_bg: Rgb::new(0, 0, 0),
        cursor_color: Rgb::new(0xff, 0xff, 0xff),
        title: None,
        seq: 0,
    }
}

// --- the gate, per real production loop --------------------------------------

#[tokio::test]
#[ignore = "HARD cross-uid gate vs the REAL coord accept loop: needs sudo + nobody + python3; --ignored"]
async fn coord_accept_loop_rejects_a_real_second_uid_and_serves_same_uid() {
    let py = require_privileged();
    let base = world_traversable_dir();
    let sock = base.0.join("coord.sock");
    let listener = bind_world_connectable(&sock);

    let ctx = Arc::new(crawmux_coord::CoordContext::new(Config::default()));
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let loop_task = tokio::spawn(crawmux_coord::serve_accept_loop(listener, ctx, async {
        let _ = stop_rx.await;
    }));

    let hello = Hello::new(ChannelId::HostCoord, CodecId::Postcard).encode();
    assert!(
        nobody_is_rejected(&py, &sock, &hello).await,
        "coord: a second uid MUST be rejected (it received a HelloAck → the public loop's gate is not enforced)"
    );
    assert!(
        same_uid_hello_served(&sock, ChannelId::HostCoord).await,
        "coord: a same-uid peer must be served (else 'rejected' is a false positive from a broken loop)"
    );

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), loop_task).await;
    eprintln!("coord loop: second uid rejected, same uid served ✓");
}

#[tokio::test]
#[ignore = "HARD cross-uid gate vs the REAL ViewerHub accept loop: needs sudo + nobody + python3; --ignored"]
async fn viewer_hub_accept_loop_rejects_a_real_second_uid_and_serves_same_uid() {
    use crawmux_host::viewer_hub::{HubControl, ScreenState, ViewerHub};

    let py = require_privileged();
    let base = world_traversable_dir();
    let sock = base.0.join("view.sock");
    let listener = bind_world_connectable(&sock);

    // Keep `_screen_tx` alive for the whole test so the hub's grid producer stays open.
    let (_screen_tx, screen_rx) = tokio::sync::watch::channel(Arc::new(ScreenState {
        snapshot: Arc::new(min_snapshot()),
        bell: 0,
        exited: None,
    }));
    let (in_tx, _in_rx) = tokio::sync::mpsc::channel(8);
    let (rs_tx, _rs_rx) = tokio::sync::watch::channel(None);
    let hub = Arc::new(ViewerHub::new(
        Config::default(),
        screen_rx,
        HubControl {
            input: in_tx,
            resize: rs_tx,
        },
        std::process::id(),
    ));

    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let hub_task = Arc::clone(&hub);
    let loop_task = tokio::spawn(async move {
        hub_task
            .serve(listener, async {
                let _ = stop_rx.await;
            })
            .await;
    });

    let hello = Hello::new(ChannelId::ViewerHost, CodecId::Postcard).encode();
    assert!(
        nobody_is_rejected(&py, &sock, &hello).await,
        "viewer: a second uid MUST be rejected (it received a HelloAck → the public loop's gate is not enforced)"
    );
    assert!(
        same_uid_hello_served(&sock, ChannelId::ViewerHost).await,
        "viewer: a same-uid peer must be served (else 'rejected' is a false positive)"
    );

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), loop_task).await;
    eprintln!("ViewerHub loop: second uid rejected, same uid served ✓");
}

#[tokio::test]
#[ignore = "HARD cross-uid gate vs the REAL status accept loop: needs sudo + nobody + python3; --ignored"]
async fn status_accept_loop_rejects_a_real_second_uid_and_serves_same_uid() {
    let py = require_privileged();
    let base = world_traversable_dir();
    let sock = base.0.join("s.status.sock");
    let listener = bind_world_connectable(&sock);

    // The STATUS channel is one-way (no reply), so the rejection is observed **server-side**:
    // a rejected frame never reaches the sink.
    let (sink_tx, mut sink_rx) = tokio::sync::mpsc::channel::<HookEvent>(8);
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let loop_task = tokio::spawn(crawmux_host::status_listener::serve_status(
        listener,
        sink_tx,
        async {
            let _ = stop_rx.await;
        },
    ));

    let frame = encode_status_frame(&sample_hook_event()).expect("encode status frame");

    // Negative: nobody sends a well-formed frame; the accept-time gate drops it, so nothing
    // reaches the sink. (The probe's own exit code is irrelevant — STATUS sends no reply.)
    let _ = nobody_is_rejected(&py, &sock, &frame).await;
    let leaked = tokio::time::timeout(Duration::from_millis(500), sink_rx.recv()).await;
    assert!(
        leaked.is_err(),
        "status: a second uid's frame MUST be dropped at accept (the sink received {leaked:?})"
    );

    // Positive control: a same-uid frame IS forwarded to the sink.
    {
        let mut c = tokio::net::UnixStream::connect(&sock).await.unwrap();
        c.write_all(&frame).await.unwrap();
        c.shutdown().await.unwrap();
    }
    let served = tokio::time::timeout(Duration::from_secs(2), sink_rx.recv()).await;
    assert!(
        matches!(served, Ok(Some(_))),
        "status: a same-uid frame must reach the sink (got {served:?})"
    );

    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(2), loop_task).await;
    eprintln!("status loop: second uid dropped, same uid forwarded ✓");
}
