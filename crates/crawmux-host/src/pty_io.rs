//! PtyIo — the async read/write loop bridging the PTY master and the VT engine
//! (spec §4.2 / §7.1).
//!
//! The loop reads the program's output from the PTY master, feeds it to the
//! [`VtBackend`] (which updates the authoritative grid), and writes any **device-
//! query response bytes** the engine returns straight back to the master so a
//! querying TUI does not hang. A bounded [`PtyCommand`] channel delivers the
//! producer's byte-bearing input — semantic `Key`/`Paste` from the hub, encoded
//! HERE against the **live** `backend.mode_flags()` (§7.5; the M5 `HubCommand`
//! contract), plus raw `Write` for tests — and a separate out-of-band
//! [`ResizeWatch`] delivers latest-wins resizes that are never gated behind the
//! byte backpressure (§6.4). The `after` observer hands the backend to the M7
//! producer after every grid-changing step, which publishes `ScreenState` to the
//! hub's watch.
//!
//! Fanning snapshots/deltas out to viewers is the ViewerHub's job (M5); PtyIo
//! hands the backend (with its final grid) back when the master reaches EOF
//! (the child exited).

#![cfg(unix)]

use std::io;
use std::os::fd::{AsRawFd, OwnedFd};

use tokio::io::unix::AsyncFd;
use tokio::io::Interest;
use tokio::sync::mpsc;

use crawmux_core::input::InputEvent;
use crawmux_vt::VtBackend;

use crate::input_encoder::{encode, wrap_paste, EncodeOptions};
use crate::output_ring::OutputRing;
use crate::pty::set_winsize;
use crate::viewer_hub::HubCommand;

/// Read chunk size for draining the PTY master.
const READ_BUF: usize = 8192;

/// Soft cap: stop accepting viewer input once `outbound` reaches this, so the bounded
/// input mpsc backpressures the sender rather than the queue growing unboundedly.
const MAX_OUTBOUND: usize = 1 << 20; // 1 MiB

/// Hard ceiling: an absolute bound on `outbound`. Viewer input is gated at
/// [`MAX_OUTBOUND`], but engine **response** bytes are appended unconditionally
/// (the engine must process the program's output), so a pathological child that
/// emits device queries forever yet never reads the answers could otherwise grow
/// `outbound` without bound. Past this ceiling the child is not draining and we
/// refuse to buffer further — `run` errors out and the Supervisor tears the session
/// down, rather than letting a child OOM the host (§13). That teardown is concrete:
/// the daemon's pump finalizer fires a producer-failed signal into `run_session`,
/// which runs the §4.5 group teardown (see `host_runtime`/`session`) — a still-live
/// child is not left frozen.
const OUTBOUND_HARD_CAP: usize = 16 << 20; // 16 MiB

/// What [`PtyIo::run`] yields when the session ends (master EOF): the VT backend
/// with its final grid, and the host-local ring buffer of recent raw output.
pub struct PtyOutcome<B> {
    /// The VT backend (its grid is the authoritative final screen).
    pub backend: B,
    /// The host-local raw-output ring (§4.5) — reviewable via attach, never shipped.
    pub output: OutputRing,
}

/// One byte-bearing producer command for the PTY loop. The hub's [`HubCommand`]
/// (`Key`/`Paste`) maps 1:1 via `From`, so the hub's receiver passes straight
/// through the `Into` bound on [`PtyIo::run`]; resizes travel the separate
/// out-of-band [`ResizeWatch`], hub-written end to end (§6.4). `Write` is the
/// raw already-encoded path (device-query responses are internal, so in
/// production nothing outside this module writes raw bytes — tests do).
///
/// Encoding happens HERE, not in the hub, because the §7.5 encoder needs the
/// **live** `backend.mode_flags()` and the backend lives inside the running
/// loop (the M5 `HubCommand` AIDEV-NOTE names this contract).
///
/// [`HubCommand`]: crate::viewer_hub::HubCommand
#[derive(Clone, PartialEq, Eq)]
pub enum PtyCommand {
    /// Already-encoded bytes for the master.
    Write(Vec<u8>),
    /// A controller key event — encoded against the live mode flags.
    Key(InputEvent),
    /// An assembled, already-capped paste — wrapped per the live bracketed-paste
    /// mode.
    Paste(String),
}

/// The out-of-band resize input: latest-wins (a resize storm coalesces) and
/// deliberately NOT subject to the byte-bearing command backpressure — a resize
/// adds no outbound bytes, and §6.4's newly-granted-controller resize must take
/// effect promptly even when a non-reading child has the input path
/// backpressured.
pub type ResizeWatch = tokio::sync::watch::Receiver<Option<(u16, u16)>>;

impl From<HubCommand> for PtyCommand {
    fn from(c: HubCommand) -> Self {
        match c {
            HubCommand::Key { event } => Self::Key(event),
            HubCommand::Paste { text } => Self::Paste(text),
        }
    }
}

/// Why the run loop is handing the backend to the `after` observer: the grid
/// (may have) changed. The M7 producer publishes a fresh snapshot to the
/// `ScreenWatch` on each (the watch coalesces, §7.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PtyMoment {
    /// A batch of program output was fed to the engine.
    Output,
    /// A resize was applied (winsize + engine).
    Resized,
}

/// The PTY read/write loop over the master fd + the VT engine.
pub struct PtyIo<B: VtBackend> {
    master: AsyncFd<OwnedFd>,
    backend: B,
    /// Host-local ring of recent raw PTY output (§4.5).
    output: OutputRing,
}

impl<B: VtBackend> PtyIo<B> {
    /// Wrap the PTY `master` + the VT `backend`. The master is set non-blocking
    /// (required for async readiness).
    pub fn new(master: OwnedFd, backend: B) -> io::Result<Self> {
        set_nonblocking(master.as_raw_fd())?;
        let master = AsyncFd::with_interest(master, Interest::READABLE | Interest::WRITABLE)?;
        Ok(Self {
            master,
            backend,
            output: OutputRing::default(),
        })
    }

    /// Apply one (hub-clamped) resize: `TIOCSWINSZ` is non-fatal by design —
    /// the grid still resizes and the fan-out stays coherent; the child merely
    /// misses its `SIGWINCH` (and a non-PTY test fd has no winsize).
    fn apply_resize(&mut self, cols: u16, rows: u16, after: &mut impl FnMut(&mut B, PtyMoment)) {
        if let Err(e) = set_winsize(self.master.get_ref().as_raw_fd(), cols, rows) {
            tracing::warn!(error = %e, "TIOCSWINSZ failed; resizing engine only");
        }
        self.backend.resize(cols, rows);
        after(&mut self.backend, PtyMoment::Resized);
    }

    /// Run until the master reaches EOF (the child exited), returning the backend
    /// (with its final grid). `commands` delivers byte-bearing producer commands
    /// (backpressured); `resizes` is the out-of-band latest-wins resize input
    /// (never gated — see [`ResizeWatch`]); when both close, the loop keeps
    /// serving the master until EOF. `after` observes
    /// the backend right after every grid-changing step (output batch / resize)
    /// — the M7 producer publishes snapshots from it; pass `|_, _| {}` when no
    /// observation is needed.
    ///
    // AIDEV-NOTE: deadlock-free pump (§7.2). The read side must NEVER block on a
    // write: if the child stops reading its stdin and a write (a viewer paste, or a
    // response) fills the master write buffer, an inline `write_all` in the read path
    // would park the loop, stop draining the child's output, the child would then
    // block writing — a classic PTY deadlock. So reads and the engine ENQUEUE into an
    // `outbound` buffer that a separate writable arm drains; the read arm never awaits
    // writability. Three layers bound `outbound`: input is gated at MAX_OUTBOUND
    // (backpressures the bounded mpsc sender), a child that never drains hits the
    // OUTBOUND_HARD_CAP ceiling (run errors → Supervisor teardown, no host OOM), and
    // the select! is deliberately NOT `biased` so continuous program output cannot
    // starve viewer input (a user must be able to ^C through a runaway output
    // burst) — the same fairness keeps the out-of-band resize arm serviced too.
    //
    // AIDEV-NOTE: `run`'s Ok/Err taxonomy (what the M7 finalizer keys its teardown
    // decision on — child-gone vs master-wedged):
    //   * Ok (clean end, child already gone): EPIPE/ECONNRESET on a master WRITE (the
    //     child closed its read end), and EIO or a 0-length READ (the slave is fully
    //     closed) — these are child-gone signals; the final grid is returned and the
    //     daemon reaps for the code.
    //   * Err (pump wedged, child potentially STILL ALIVE → the finalizer signals a
    //     §4.5 teardown): OUTBOUND_HARD_CAP overflow (child not draining), a
    //     `WriteZero` (a nonempty master write returned 0 — the master is wedged, which
    //     does NOT imply the child exited, so routing it to Ok would park the finalizer
    //     with a live child and re-freeze the session), and any OTHER write/read error
    //     that is not one of the child-gone kinds above.
    pub async fn run<C: Into<PtyCommand>>(
        mut self,
        mut commands: mpsc::Receiver<C>,
        mut resizes: ResizeWatch,
        opts: EncodeOptions,
        mut after: impl FnMut(&mut B, PtyMoment),
    ) -> io::Result<PtyOutcome<B>> {
        use std::collections::VecDeque;
        let mut buf = vec![0u8; READ_BUF];
        let mut outbound: VecDeque<u8> = VecDeque::new();
        let mut input_open = true;
        let mut resizes_open = true;
        // Apply a resize that was already pending before the loop started
        // (e.g. the controller's initial §6.4 Resize racing the spawn).
        if let Some((cols, rows)) = *resizes.borrow_and_update() {
            self.apply_resize(cols, rows, &mut after);
        }
        loop {
            let want_write = !outbound.is_empty();
            let want_input = input_open && outbound.len() < MAX_OUTBOUND;
            tokio::select! {
                // Drain queued bytes whenever the master can accept them. This is the
                // ONLY place we write, so a stalled write can never block reads.
                writable = self.master.writable(), if want_write => {
                    let mut guard = writable?;
                    let (front, _) = outbound.as_slices();
                    match guard.try_io(|fd| write_fd(fd.get_ref().as_raw_fd(), front)) {
                        Ok(Ok(0)) => return Err(io::ErrorKind::WriteZero.into()),
                        Ok(Ok(n)) => drop(outbound.drain(..n)),
                        // The child closed its end (EPIPE/ECONNRESET) — it has exited.
                        // Stop cleanly so the final grid is still returned; the unsent
                        // bytes are moot. (Rust ignores SIGPIPE, so this is an error,
                        // not a signal.)
                        Ok(Err(ref e))
                            if matches!(
                                e.kind(),
                                io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset
                            ) =>
                        {
                            break
                        }
                        Ok(Err(e)) => return Err(e),
                        Err(_would_block) => {} // not actually writable; re-loop
                    }
                }
                // Read program output → feed the engine → queue any response bytes.
                readable = self.master.readable() => {
                    let n = {
                        let mut guard = readable?;
                        match guard.try_io(|fd| read_fd(fd.get_ref().as_raw_fd(), &mut buf)) {
                            Ok(Ok(n)) => n,
                            // A PTY master returns EIO (not a 0-length EOF) once the
                            // slave side is fully closed — i.e. the child exited. Treat
                            // it as end-of-stream, not an error (a pipe/socket-like fd
                            // instead returns 0, handled just below).
                            Ok(Err(ref e)) if e.raw_os_error() == Some(libc::EIO) => break,
                            Ok(Err(e)) => return Err(e),
                            Err(_would_block) => continue, // spurious readiness
                        }
                    };
                    if n == 0 {
                        break; // EOF — the slave closed (pipe/socket-like fd)
                    }
                    // Capture the raw output host-locally (§4.5) before parsing it.
                    self.output.push(&buf[..n]);
                    let response = self.backend.feed_bytes(&buf[..n]);
                    // Preflight the cap BEFORE extending, so `outbound` is a literal
                    // hard bound that even a single oversized response cannot breach.
                    if outbound.len() + response.len() > OUTBOUND_HARD_CAP {
                        return Err(outbound_overflow());
                    }
                    outbound.extend(response);
                    after(&mut self.backend, PtyMoment::Output);
                }
                // Queue a byte-bearing producer command (bounded → backpressures
                // the sender via the `want_input` gate).
                msg = commands.recv(), if want_input => {
                    match msg.map(Into::into) {
                        Some(PtyCommand::Write(bytes)) => {
                            if outbound.len() + bytes.len() > OUTBOUND_HARD_CAP {
                                return Err(outbound_overflow());
                            }
                            outbound.extend(bytes);
                        }
                        // Encoded HERE against the LIVE mode flags (§7.5).
                        Some(PtyCommand::Key(event)) => {
                            let bytes = encode(&event, self.backend.mode_flags(), opts);
                            if outbound.len() + bytes.len() > OUTBOUND_HARD_CAP {
                                return Err(outbound_overflow());
                            }
                            outbound.extend(bytes);
                        }
                        Some(PtyCommand::Paste(text)) => {
                            let bytes =
                                wrap_paste(&text, self.backend.mode_flags().bracketed_paste);
                            if outbound.len() + bytes.len() > OUTBOUND_HARD_CAP {
                                return Err(outbound_overflow());
                            }
                            outbound.extend(bytes);
                        }
                        None => input_open = false, // command channel closed; stop polling it
                    }
                }
                // Out-of-band resize: latest-wins and NEVER gated behind the byte
                // backpressure (it adds no outbound bytes; §6.4 wants a newly-
                // granted controller's resize applied promptly even when a
                // non-reading child has the input path saturated).
                changed = resizes.changed(), if resizes_open => {
                    match changed {
                        Ok(()) => {
                            if let Some((cols, rows)) = *resizes.borrow_and_update() {
                                self.apply_resize(cols, rows, &mut after);
                            }
                        }
                        Err(_) => resizes_open = false, // sender gone; no more resizes
                    }
                }
            }
        }
        Ok(PtyOutcome {
            backend: self.backend,
            output: self.output,
        })
    }
}

fn outbound_overflow() -> io::Error {
    io::Error::other("PTY outbound buffer overflow: the child is not reading its input")
}

fn set_nonblocking(fd: i32) -> io::Result<()> {
    use nix::fcntl::{fcntl, FcntlArg, OFlag};
    let flags = OFlag::from_bits_truncate(fcntl(fd, FcntlArg::F_GETFL).map_err(errno)?);
    fcntl(fd, FcntlArg::F_SETFL(flags | OFlag::O_NONBLOCK)).map_err(errno)?;
    Ok(())
}

// AIDEV-NOTE: read_fd/write_fd retry EINTR internally so a benign signal never
// surfaces as a fatal I/O error to the run loop. EAGAIN is NOT retried here — it is
// returned (as WouldBlock) so AsyncFd::try_io clears readiness and the loop re-parks.
fn read_fd(fd: i32, buf: &mut [u8]) -> io::Result<usize> {
    loop {
        // SAFETY: `fd` is a valid open fd; `buf` is a valid writable slice.
        let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
        if n < 0 {
            let e = io::Error::last_os_error();
            if e.kind() == io::ErrorKind::Interrupted {
                continue; // EINTR — retry, do not abort the session
            }
            return Err(e);
        }
        return Ok(n as usize);
    }
}

fn write_fd(fd: i32, buf: &[u8]) -> io::Result<usize> {
    loop {
        // SAFETY: `fd` is a valid open fd; `buf` is a valid readable slice.
        let n = unsafe { libc::write(fd, buf.as_ptr().cast(), buf.len()) };
        if n < 0 {
            let e = io::Error::last_os_error();
            if e.kind() == io::ErrorKind::Interrupted {
                continue; // EINTR — retry
            }
            return Err(e);
        }
        return Ok(n as usize);
    }
}

fn errno(e: nix::errno::Errno) -> io::Error {
    io::Error::from_raw_os_error(e as i32)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::screen::{ScreenDelta, ScreenSnapshot};
    use crawmux_vt::{ModeFlags, Vt100Backend};
    use std::os::unix::net::UnixStream as StdUnixStream;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// Generous bound for loaded-machine robustness.
    const RECV_LONG: Duration = Duration::from_secs(10);
    use tokio::net::UnixStream;

    /// A test backend that answers a marker query with a canned response — exercises
    /// the response-to-master path without depending on a real engine's DA format.
    struct EchoQueryBackend {
        fed: Vec<u8>,
    }
    impl VtBackend for EchoQueryBackend {
        fn feed_bytes(&mut self, bytes: &[u8]) -> Vec<u8> {
            self.fed.extend_from_slice(bytes);
            if self.fed.windows(5).any(|w| w == b"QUERY") {
                b"ANSWER".to_vec()
            } else {
                Vec::new()
            }
        }
        fn resize(&mut self, _cols: u16, _rows: u16) {}
        fn snapshot(&mut self) -> ScreenSnapshot {
            unreachable!("PtyIo::run never calls snapshot (that is the ViewerHub's job)")
        }
        fn mode_flags(&self) -> ModeFlags {
            unreachable!("PtyIo::run never calls mode_flags")
        }
        fn diff(&mut self, _baseline: &ScreenSnapshot) -> ScreenDelta {
            unreachable!()
        }
    }

    /// A test backend whose every feed emits more than the hard cap — to drive the
    /// outbound-overflow guard without needing a real query flood.
    struct FloodBackend;
    impl VtBackend for FloodBackend {
        fn feed_bytes(&mut self, _bytes: &[u8]) -> Vec<u8> {
            vec![0u8; OUTBOUND_HARD_CAP + 1]
        }
        fn resize(&mut self, _cols: u16, _rows: u16) {}
        fn snapshot(&mut self) -> ScreenSnapshot {
            unreachable!()
        }
        fn mode_flags(&self) -> ModeFlags {
            unreachable!()
        }
        fn diff(&mut self, _baseline: &ScreenSnapshot) -> ScreenDelta {
            unreachable!()
        }
    }

    /// A connected pair of fds: (master for PtyIo, child end as an async stream).
    fn pty_like_pair() -> (OwnedFd, UnixStream) {
        let (master, child) = StdUnixStream::pair().unwrap();
        child.set_nonblocking(true).unwrap();
        let child = UnixStream::from_std(child).unwrap();
        (OwnedFd::from(master), child)
    }

    #[tokio::test]
    async fn device_query_response_is_written_back_to_the_master() {
        let (master, mut child) = pty_like_pair();
        let (_tx, rx) = mpsc::channel::<PtyCommand>(8);
        let io = PtyIo::new(master, EchoQueryBackend { fed: Vec::new() }).unwrap();
        let handle = tokio::spawn(io.run(
            rx,
            tokio::sync::watch::channel(None).1,
            EncodeOptions::default(),
            |_, _| {},
        ));

        // The "program" emits a query → PtyIo feeds it → writes the response back.
        child.write_all(b"QUERY").await.unwrap();
        let mut buf = [0u8; 16];
        let n = child.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"ANSWER");

        drop(child); // EOF → run returns
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn input_bytes_are_written_to_the_master() {
        let (master, mut child) = pty_like_pair();
        let (tx, rx) = mpsc::channel(8);
        let io = PtyIo::new(master, EchoQueryBackend { fed: Vec::new() }).unwrap();
        let handle = tokio::spawn(io.run(
            rx,
            tokio::sync::watch::channel(None).1,
            EncodeOptions::default(),
            |_, _| {},
        ));

        tx.send(PtyCommand::Write(b"hello-from-viewer".to_vec()))
            .await
            .unwrap();
        let mut buf = [0u8; 32];
        let n = child.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"hello-from-viewer");

        drop(child);
        drop(tx);
        handle.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn read_side_is_not_blocked_by_an_unconsumed_write() {
        // The deadlock the queue design prevents: queue a large input the child never
        // reads (it backs up in the master write buffer), then have the child write
        // far more than the master read buffer WITHOUT reading. If the read side were
        // ever parked on the stuck write (the old inline-write design), the child's
        // output write would block forever; the timeout turns that into a clean fail.
        let (master, mut child) = pty_like_pair();
        let (tx, rx) = mpsc::channel(8);
        let handle = tokio::spawn(
            PtyIo::new(master, Vt100Backend::new(80, 24, 64))
                .unwrap()
                .run(
                    rx,
                    tokio::sync::watch::channel(None).1,
                    EncodeOptions::default(),
                    |_, _| {},
                ),
        );

        tx.send(PtyCommand::Write(vec![b'z'; 2_000_000])) // child will never read this
            .await
            .unwrap();

        let big = vec![b'o'; 1_000_000];
        tokio::time::timeout(std::time::Duration::from_secs(10), child.write_all(&big))
            .await
            .expect("read side deadlocked: the child's output write never completed")
            .unwrap();

        drop(tx);
        drop(child);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(10), handle).await;
    }

    #[tokio::test]
    async fn outbound_overflow_when_child_never_drains_is_an_error_not_an_oom() {
        // A child that emits output (→ flooded responses) but never reads its input
        // must not grow `outbound` unboundedly: past the hard cap, run errors out.
        let (master, mut child) = pty_like_pair();
        let (_tx, rx) = mpsc::channel::<PtyCommand>(8);
        let handle = tokio::spawn(PtyIo::new(master, FloodBackend).unwrap().run(
            rx,
            tokio::sync::watch::channel(None).1,
            EncodeOptions::default(),
            |_, _| {},
        ));
        child.write_all(b"x").await.unwrap(); // one feed → response > hard cap
        let result = tokio::time::timeout(std::time::Duration::from_secs(10), handle)
            .await
            .expect("run must terminate, never hang or OOM")
            .unwrap();
        assert!(result.is_err(), "outbound overflow must be a clean Err");
        drop(child);
    }

    #[tokio::test]
    async fn pty_master_eio_after_slave_close_is_a_clean_eof() {
        // On a REAL pty, reading the master after the slave is fully closed yields
        // EIO (Linux) or 0 (macOS) — both must end `run` cleanly with Ok, not Err.
        let pty = nix::pty::openpty(None, None).unwrap();
        // Write through the slave then close it: the master drains "hi", then the
        // next read reports the slave is gone.
        {
            use std::io::Write;
            let mut slave = std::fs::File::from(pty.slave);
            slave.write_all(b"hi").unwrap();
        }
        let (_tx, rx) = mpsc::channel::<PtyCommand>(8);
        let io = PtyIo::new(pty.master, Vt100Backend::new(80, 24, 64)).unwrap();
        let mut outcome = io
            .run(
                rx,
                tokio::sync::watch::channel(None).1,
                EncodeOptions::default(),
                |_, _| {},
            )
            .await
            .expect("EIO/EOF must be a clean exit");
        let snap = outcome.backend.snapshot();
        assert_eq!(snap.cells[0].glyph, "h", "buffered output reached the grid");
        assert_eq!(snap.cells[1].glyph, "i");
    }

    #[tokio::test]
    async fn program_output_updates_the_backend_grid() {
        let (master, child) = pty_like_pair();
        let (_tx, rx) = mpsc::channel::<PtyCommand>(8);
        // Write the program output then close the child end (buffered for the master).
        let mut child_std = child.into_std().unwrap();
        {
            use std::io::Write;
            child_std.write_all(b"Hello").unwrap();
        }
        drop(child_std); // close → master will EOF after draining "Hello"

        let io = PtyIo::new(master, Vt100Backend::new(80, 24, 64)).unwrap();
        let mut outcome = io
            .run(
                rx,
                tokio::sync::watch::channel(None).1,
                EncodeOptions::default(),
                |_, _| {},
            )
            .await
            .unwrap();

        let snap = outcome.backend.snapshot();
        let row0: String = (0..5)
            .map(|c| snap.cells[c].glyph.as_str())
            .collect::<Vec<_>>()
            .join("");
        assert_eq!(row0, "Hello", "the program output reached the engine grid");
        // The raw output was also captured host-locally in the ring (§4.5).
        assert_eq!(
            outcome.output.contents(),
            b"Hello",
            "the raw output reached the host-local ring buffer"
        );
    }

    // --- the L115 review round's mutation pins ------------------------------

    /// W7: the MAX_OUTBOUND backpressure gate — with the gate, a producer whose
    /// child never drains observes send-side backpressure (the capacity-8
    /// channel fills and a further send does NOT complete); without it, the
    /// pump keeps recv'ing and the send sails through.
    #[tokio::test]
    async fn a_non_draining_child_backpressures_the_command_sender() {
        let (master, mut child) = pty_like_pair();
        let (tx, rx) = mpsc::channel::<PtyCommand>(8);
        let io = PtyIo::new(master, EchoQueryBackend { fed: Vec::new() }).unwrap();
        let handle = tokio::spawn(io.run(
            rx,
            tokio::sync::watch::channel(None).1,
            EncodeOptions::default(),
            |_, _| {},
        ));

        // One oversized write fills outbound well past MAX_OUTBOUND even after
        // the kernel socket buffer absorbs its fill (accepted: the gate is
        // checked before recv, not per message)…
        tx.send(PtyCommand::Write(vec![b'z'; MAX_OUTBOUND + (4 << 20)]))
            .await
            .unwrap();
        // …then fill the channel itself; the pump must NOT drain it.
        for _ in 0..8 {
            tx.send(PtyCommand::Write(vec![b'y'])).await.unwrap();
        }
        let blocked = tokio::time::timeout(
            Duration::from_millis(500),
            tx.send(PtyCommand::Write(vec![b'x'])),
        )
        .await;
        assert!(
            blocked.is_err(),
            "the 9th send must backpressure: {blocked:?}"
        );

        drop(tx);
        // End via a write-shutdown (clean read-EOF): dropping the peer with
        // unread data raises socketpair-only ECONNRESET on the master's read
        // (environment-dependent; a real PTY reports handled EIO instead).
        child.shutdown().await.unwrap();
        tokio::time::timeout(RECV_LONG, handle)
            .await
            .expect("terminates")
            .unwrap()
            .unwrap();
    }

    /// W8: a peer that closed its READ side makes master writes fail EPIPE —
    /// deterministically — and `run` must end CLEANLY (Ok) with the final grid.
    #[tokio::test]
    async fn a_write_to_a_read_closed_peer_is_a_clean_break_not_an_error() {
        let (master, child) = StdUnixStream::pair().unwrap();
        child.shutdown(std::net::Shutdown::Read).unwrap();
        let (tx, rx) = mpsc::channel::<PtyCommand>(8);
        let io = PtyIo::new(OwnedFd::from(master), EchoQueryBackend { fed: Vec::new() }).unwrap();
        let handle = tokio::spawn(io.run(
            rx,
            tokio::sync::watch::channel(None).1,
            EncodeOptions::default(),
            |_, _| {},
        ));

        // Enough bytes to overrun the socket buffer and surface the EPIPE.
        for _ in 0..64 {
            if tx
                .send(PtyCommand::Write(vec![b'p'; 64 * 1024]))
                .await
                .is_err()
            {
                break; // the pump already ended cleanly
            }
        }
        drop(tx);
        drop(child);
        tokio::time::timeout(RECV_LONG, handle)
            .await
            .expect("terminates")
            .unwrap()
            .expect("EPIPE is a clean break, not an Err");
    }

    /// W9: partial-write bookkeeping — a large patterned payload must arrive
    /// byte-exact at the child (an `outbound.clear()`-style regression loses
    /// the tail after the first partial write and hangs this test's read loop).
    #[tokio::test]
    async fn queued_input_is_delivered_byte_exact_across_partial_writes() {
        let (master, mut child) = pty_like_pair();
        let (tx, rx) = mpsc::channel::<PtyCommand>(8);
        let io = PtyIo::new(master, EchoQueryBackend { fed: Vec::new() }).unwrap();
        let handle = tokio::spawn(io.run(
            rx,
            tokio::sync::watch::channel(None).1,
            EncodeOptions::default(),
            |_, _| {},
        ));

        let payload: Vec<u8> = (0..1_000_000u32).map(|i| (i % 251) as u8).collect();
        tx.send(PtyCommand::Write(payload.clone())).await.unwrap();

        let mut got = Vec::with_capacity(payload.len());
        let mut buf = vec![0u8; 64 * 1024];
        while got.len() < payload.len() {
            let n = tokio::time::timeout(RECV_LONG, child.read(&mut buf))
                .await
                .expect("bytes within the deadline")
                .unwrap();
            assert_ne!(n, 0, "master closed early");
            got.extend_from_slice(&buf[..n]);
        }
        assert_eq!(got, payload, "byte-exact delivery across partial writes");

        drop(tx);
        drop(child);
        handle.await.unwrap().unwrap();
    }

    /// W13: the outbound hard cap is enforced on the byte-bearing command arms
    /// (not only on engine responses): a single over-cap Write to a
    /// non-draining child must end `run` with the overflow error.
    #[tokio::test]
    async fn an_over_cap_command_errors_instead_of_unbounded_buffering() {
        let (master, _child) = pty_like_pair();
        let (tx, rx) = mpsc::channel::<PtyCommand>(8);
        let io = PtyIo::new(master, EchoQueryBackend { fed: Vec::new() }).unwrap();
        let handle = tokio::spawn(io.run(
            rx,
            tokio::sync::watch::channel(None).1,
            EncodeOptions::default(),
            |_, _| {},
        ));
        tx.send(PtyCommand::Write(vec![b'z'; OUTBOUND_HARD_CAP + 1]))
            .await
            .unwrap();
        let err = tokio::time::timeout(RECV_LONG, handle)
            .await
            .expect("terminates")
            .unwrap();
        assert!(err.is_err(), "over-cap must be an error");
    }

    /// W11 + C2: on a REAL pty, a resize actually lands in the kernel winsize
    /// (TIOCGWINSZ round-trip) — pinning that set_winsize is not removable.
    #[tokio::test]
    async fn a_resize_lands_in_the_kernel_winsize_on_a_real_pty() {
        let pty = nix::pty::openpty(None, None).unwrap();
        let slave_fd = {
            use std::os::fd::AsRawFd;
            pty.slave.as_raw_fd()
        };
        let _slave_keepalive = pty.slave; // keep the slave open (no EIO)
        let (tx, rx) = mpsc::channel::<PtyCommand>(8);
        let (resize_tx, resize_rx) = tokio::sync::watch::channel(None);
        let io = PtyIo::new(pty.master, Vt100Backend::new(80, 24, 64)).unwrap();
        let handle = tokio::spawn(io.run(rx, resize_rx, EncodeOptions::default(), |_, _| {}));

        resize_tx.send(Some((100, 40))).unwrap();

        let deadline = std::time::Instant::now() + RECV_LONG;
        loop {
            let mut ws = nix::pty::Winsize {
                ws_row: 0,
                ws_col: 0,
                ws_xpixel: 0,
                ws_ypixel: 0,
            };
            let rc = unsafe { libc::ioctl(slave_fd, libc::TIOCGWINSZ, &mut ws) };
            assert_ne!(rc, -1, "TIOCGWINSZ failed");
            if (ws.ws_col, ws.ws_row) == (100, 40) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "winsize never reached (100,40): got ({}, {})",
                ws.ws_col,
                ws.ws_row
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        drop(tx);
        drop(resize_tx);
        drop(_slave_keepalive); // EIO/EOF ends the pump
        tokio::time::timeout(RECV_LONG, handle)
            .await
            .expect("terminates")
            .unwrap()
            .unwrap();
    }

    /// C2: a resize is serviced PROMPTLY even while the byte path is fully
    /// backpressured by a non-draining child (the out-of-band watch is never
    /// gated) — pinned via the `after(Resized)` observation on the backend.
    #[tokio::test]
    async fn a_resize_is_not_stuck_behind_byte_backpressure() {
        struct ResizeProbe {
            resized: std::sync::Arc<std::sync::Mutex<Vec<(u16, u16)>>>,
        }
        impl VtBackend for ResizeProbe {
            fn feed_bytes(&mut self, _b: &[u8]) -> Vec<u8> {
                Vec::new()
            }
            fn resize(&mut self, cols: u16, rows: u16) {
                self.resized.lock().unwrap().push((cols, rows));
            }
            fn snapshot(&mut self) -> ScreenSnapshot {
                unreachable!()
            }
            fn mode_flags(&self) -> ModeFlags {
                ModeFlags::default()
            }
            fn diff(&mut self, _baseline: &ScreenSnapshot) -> ScreenDelta {
                unreachable!()
            }
        }

        let (master, mut child) = pty_like_pair();
        let resized = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (tx, rx) = mpsc::channel::<PtyCommand>(8);
        let (resize_tx, resize_rx) = tokio::sync::watch::channel(None);
        let io = PtyIo::new(
            master,
            ResizeProbe {
                resized: resized.clone(),
            },
        )
        .unwrap();
        let handle = tokio::spawn(io.run(rx, resize_rx, EncodeOptions::default(), |_, _| {}));

        // Saturate the byte path (gate closes: outbound > MAX_OUTBOUND even
        // after the kernel socket buffer absorbs its fill).
        tx.send(PtyCommand::Write(vec![b'z'; MAX_OUTBOUND + (4 << 20)]))
            .await
            .unwrap();
        // The resize must still land promptly.
        resize_tx.send(Some((120, 50))).unwrap();
        let deadline = std::time::Instant::now() + RECV_LONG;
        while resized.lock().unwrap().is_empty() {
            assert!(
                std::time::Instant::now() < deadline,
                "resize stuck behind byte backpressure"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(resized.lock().unwrap().as_slice(), &[(120, 50)]);

        drop(tx);
        drop(resize_tx);
        // End via a write-shutdown (a clean read-EOF): dropping the peer with
        // megabytes still queued raises socketpair-only ECONNRESET on read (a
        // real PTY master reports EIO instead, which the pump handles).
        child.shutdown().await.unwrap();
        tokio::time::timeout(RECV_LONG, handle)
            .await
            .expect("terminates")
            .unwrap()
            .unwrap();
    }
}
