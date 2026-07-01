//! Settings **merge-confidence probe** (spec §8.3, check 1) + its host-local
//! cache and the per-launch delivery decision.
//!
//! Per-invocation `--settings` injection (§8.3 primary mode) is only safe if the
//! installed Claude **merges** the injected hooks with the operator's ambient
//! user/project hooks rather than **replacing** them (a replace would suppress
//! the operator's own hooks for that invocation). crawmux never tries to
//! re-implement Claude's cross-source hook merge; instead it runs a **bounded,
//! cached, side-effect-free probe** to establish the installed version's generic
//! `--settings`-merge semantics.
//!
//! **The probe (`run_probe`)** builds a throwaway, fully **isolated** environment:
//! - a temp dir under a caller-provided base, holding a `cfg/` (used as
//!   `CLAUDE_CONFIG_DIR`) and a `proj/` (the cwd);
//! - `cfg/settings.json` installs **only** a controlled lower-priority *sentinel*
//!   hook (so the operator's real user/project settings are never read or run);
//! - a generated `--settings` file installs a *crawmux* hook.
//!
//! Both hooks are **exec-form** (`command` + `args`, never shell-form — §13) and
//! **synchronous** marker-writers on `SessionStart`/`UserPromptSubmit`. Running
//! `claude --settings <inject> -p <noop>` then reveals the merge semantics from
//! which markers were written:
//! - **both** fired ⇒ [`MergeConfidence::Verified`] (arrays merge — injection safe);
//! - only the crawmux marker ⇒ [`MergeConfidence::NotMerged`] (replace — prefer the bundle);
//! - the crawmux marker itself missing / probe could not run ⇒ [`MergeConfidence::Inconclusive`].
//!
//! **Key property — no billable model call on the (normal) merge path.** The
//! instant **both** markers exist the child is killed and reaped; `SessionStart`
//! writes them *before* Claude reaches the model turn, so no API call is made — on
//! any platform, regardless of where credentials live (an ambient key, a creds
//! file, or the macOS login Keychain, which `env_clear` cannot strip). The abnormal
//! *replace* path (crawmux marker without the sentinel) is only **bounded** to a
//! short grace before the child is stopped — on an authenticated host Claude *may*
//! begin a turn within it (this path yields `Inconclusive`, never a cached verdict).
//! `env_clear()` + an isolated `CLAUDE_CONFIG_DIR` additionally strip the operator's
//! real hooks/plugins (and, on the common platforms, any ambient credentials),
//! keeping the probe side-effect-free. A timeout, a wait error, or the grace path
//! all yield `Inconclusive` — never a cached `NotMerged` from a race. (Empirically
//! verified against Claude **2.1.197**: `--settings` merges, exec-form args reach
//! `argv` verbatim without a shell, `SessionStart` fires pre-auth.) If a future
//! Claude gated `SessionStart` behind auth, the markers would be absent ⇒
//! `Inconclusive` ⇒ the fail-safe fallback below — never a false "merges".
//!
//! **The cache** stores a conclusive result in a host-local 0600 file under
//! `${XDG_STATE_HOME:-~/.local/state}/crawmux/`, keyed on `(claude --version,
//! crawmux version, a content fingerprint of the resolved user+project settings)`,
//! and is re-run **only when that key changes** (so it does not run on every
//! launch, survives upgrades, and needs no Coordinator IPC — the result is
//! content-identical across hosts on the machine). `Inconclusive` is **not**
//! cached (it may be transient), so a broken probe retries rather than sticking.
//!
//! **The decision** ([`choose_delivery`]) maps `(confidence, is a verified global
//! bundle installed?)` to the per-launch hook delivery: merge ⇒ per-invocation
//! injection; else a verified bundle ⇒ the bundle; else ⇒ **hooks-degraded** with
//! an actionable "run `crawmux init`" hint (the session still runs — only status
//! is degraded). This is the §8.3 *generic* check; the §8.3 *real per-session*
//! check (no recognized hook by the `STARTING` timeout ⇒ `hooks-degraded`) is the
//! StatusEngine's first-event self-test, a later M6 item.
//!
//! AIDEV-NOTE: this module is a pure library — the probe/cache/decision are
//! standalone + unit-tested (against a stub `claude`). Wiring it into the launch
//! path (choosing the mode at spawn, generating the real `--settings` content, the
//! `crawmux init` bundle + `--check` reporting the probe result) is M6 L105.

#![cfg(unix)]

use std::fmt::Write as _;
use std::fs;
use std::io;
use std::io::Read as _;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crawmux_core::fsval;

/// Default bounded wall-clock budget for the whole `claude` probe invocation
/// (§8.3: "a few seconds"). Generous enough for the ~235 MiB binary's cold start
/// plus the synchronous marker hooks; on expiry the child is killed and the probe
/// yields [`MergeConfidence::Inconclusive`] (a timeout is a fail, not a verdict).
pub const DEFAULT_PROBE_TIMEOUT: Duration = Duration::from_secs(20);

/// The noop prompt handed to `claude -p` (only to select headless mode). On the
/// normal merge path it is not sent to a model — the child is killed once both
/// markers resolve, before the model turn (see the module docs). It is deliberately
/// contentless so that even the abnormal replace path (where an authenticated host
/// could begin a turn within the grace) submits nothing meaningful.
const NOOP_PROMPT: &str = "crawmux merge probe (noop)";

/// The per-hook Claude-side timeout (seconds) for the probe's marker hooks. Small
/// — the hook only creates a file. Distinct from [`DEFAULT_PROBE_TIMEOUT`].
const HOOK_TIMEOUT_SECS: u32 = 5;

/// How often [`watch_probe`] polls the marker files + child.
const POLL_INTERVAL: Duration = Duration::from_millis(15);

/// Once the crawmux (flag-layer) marker has fired without the sentinel, wait this
/// long for the sentinel (a merge writes both in the same SessionStart phase)
/// before stopping the child. Elapsing yields `Inconclusive` (never a cached
/// `NotMerged`), so a merge that briefly lost the marker race is never mis-cached.
/// It also **bounds** the abnormal replace case to this short window before the
/// child is killed — best-effort, not the hard guarantee of the both-markers path:
/// on an authenticated host (e.g. macOS Keychain, where `env_clear` cannot strip
/// creds) Claude *may* begin a model turn during the grace. The hard "no billable
/// model call" property applies only to the merge (both-markers) path.
const SENTINEL_GRACE: Duration = Duration::from_millis(1500);

/// Bounded budget for the `claude --version` subprocess (the cache-key input) so a
/// hung version query can never block `run`.
const VERSION_TIMEOUT: Duration = Duration::from_secs(10);

/// Bounded read cap for `claude --version` output (a short line).
const VERSION_READ_CAP: u64 = 64 * 1024;

/// Bounded read cap per settings file when fingerprinting — real settings are
/// tiny; the cap prevents a pathological huge file from being read into memory.
const SETTINGS_READ_CAP: u64 = 1024 * 1024;

/// Whether the installed Claude's `--settings` flag **merges** its hook arrays
/// with the ambient (user/project) settings or **replaces** them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MergeConfidence {
    /// Both the injected crawmux hook **and** the lower-priority sentinel fired ⇒
    /// `--settings` merges arrays. Per-invocation injection is safe.
    Verified,
    /// The injected hook fired but the sentinel did **not** ⇒ this version
    /// replaces rather than merges; per-invocation injection would suppress the
    /// operator's ambient hooks. Prefer the global bundle.
    NotMerged,
    /// The probe could not confirm (the injected hook itself did not fire, or the
    /// probe could not run: spawn error / timeout / `claude` missing). Treated as
    /// a fail — never assume merge.
    Inconclusive,
}

/// The per-launch hook delivery chosen from the probe result + bundle state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookDelivery {
    /// Use the lightweight per-invocation `--settings` injection (§8.3 primary).
    PerInvocation,
    /// Fall back to the verified env-gated global bundle.
    GlobalBundle,
    /// No reliable delivery — surface [`DEGRADED_HINT`], continue with status
    /// degraded (the session itself runs normally).
    Degraded,
}

/// The actionable operator hint for the [`HookDelivery::Degraded`] path (§8.3).
pub const DEGRADED_HINT: &str = "hooks-degraded: run `crawmux init` to enable status reporting";

/// Map `(merge confidence, is a verified global bundle installed?)` to the
/// per-launch [`HookDelivery`] (§8.3 fallback chain). Pure + total.
///
/// AIDEV-NOTE(M6 L105): the `auto-install-on-first-run` config (§14, default off)
/// turns the `Degraded` case into "install the bundle, then `GlobalBundle`" — but
/// the installer is L105, so this function models only the states that exist
/// today. The launch path will orchestrate the auto-install branch around it.
#[must_use]
pub fn choose_delivery(probe: MergeConfidence, global_bundle_verified: bool) -> HookDelivery {
    match probe {
        MergeConfidence::Verified => HookDelivery::PerInvocation,
        MergeConfidence::NotMerged | MergeConfidence::Inconclusive => {
            if global_bundle_verified {
                HookDelivery::GlobalBundle
            } else {
                HookDelivery::Degraded
            }
        }
    }
}

/// Classify the merge confidence from which marker files the probe produced.
#[must_use]
fn classify_markers(crawmux_fired: bool, sentinel_fired: bool) -> MergeConfidence {
    match (crawmux_fired, sentinel_fired) {
        (true, true) => MergeConfidence::Verified,
        (true, false) => MergeConfidence::NotMerged,
        // The crawmux hook itself never fired: the probe tells us nothing.
        (false, _) => MergeConfidence::Inconclusive,
    }
}

/// Inputs describing *what* is being probed (for the cache key + the spawn).
pub struct ProbeParams<'a> {
    /// Path to the `claude` executable to probe.
    pub claude_bin: &'a Path,
    /// A writable base directory to create the throwaway probe env under (e.g.
    /// `$XDG_RUNTIME_DIR`). The probe env is created 0700 and removed on return.
    pub work_base: &'a Path,
    /// Bounded budget for the whole `claude` invocation.
    pub timeout: Duration,
}

/// Run the merge probe **once**, uncached. Never panics; any I/O or spawn failure
/// yields [`MergeConfidence::Inconclusive`] (fail-safe). Leaves no residue: the
/// throwaway probe env is removed before returning.
#[must_use]
pub fn run_probe(params: &ProbeParams) -> MergeConfidence {
    match probe_inner(params) {
        Ok(c) => c,
        Err(e) => {
            // Our own I/O errors only (no operator data / prompt / claude output
            // is ever logged — child stdio is redirected to null). §13-safe.
            tracing::debug!(error = %e, "merge probe could not run; treating as inconclusive");
            MergeConfidence::Inconclusive
        }
    }
}

/// Build the isolated env, run `claude`, and classify the markers. The temp dir
/// (a [`tempfile::TempDir`]) is removed when it drops at the end of this scope.
fn probe_inner(params: &ProbeParams) -> io::Result<MergeConfidence> {
    let root = tempfile::Builder::new()
        .prefix("crawmux-probe-")
        .tempdir_in(params.work_base)?;
    let root_path = root.path();
    // mkdtemp already yields 0700; be explicit (defense-in-depth).
    fs::set_permissions(root_path, fs::Permissions::from_mode(0o700))?;

    let cfg = root_path.join("cfg");
    let proj = root_path.join("proj");
    for d in [&cfg, &proj] {
        fs::create_dir(d)?;
        fs::set_permissions(d, fs::Permissions::from_mode(0o700))?;
    }

    let crawmux_marker = root_path.join("crawmux.fired");
    let sentinel_marker = root_path.join("sentinel.fired");
    // One shared, PATH-independent marker script: `: > "$1"` creates the file named
    // by its sole argv entry (a shell builtin + redirection — no external `touch`,
    // so a stripped PATH cannot break it). The marker path is passed per-hook as an
    // exec-form `args` entry, never embedded in shell source, so no path can be
    // misread as shell syntax.
    let mark = root_path.join("mark.sh");
    write_marker_script(&mark)?;

    // The sentinel is the *ambient* (user-layer) hook, via CLAUDE_CONFIG_DIR.
    let sentinel_settings = cfg.join("settings.json");
    fs::write(
        &sentinel_settings,
        hook_settings_bytes(&mark, &sentinel_marker)?,
    )?;
    // The crawmux hook rides the `--settings` *flag* layer.
    let inject_settings = root_path.join("inject.json");
    fs::write(
        &inject_settings,
        hook_settings_bytes(&mark, &crawmux_marker)?,
    )?;

    // env_clear() + an isolated CLAUDE_CONFIG_DIR strip the operator's real
    // hooks/plugins and (on the common platforms) any ambient credentials, keeping
    // the probe side-effect-free; on the merge path `watch_probe` also avoids a
    // billable model turn on any platform by killing the child the moment both
    // markers resolve. PATH is preserved so `claude` and the marker hooks' `/bin/sh`
    // resolve.
    let path = std::env::var_os("PATH").unwrap_or_default();
    let mut child = Command::new(params.claude_bin)
        .arg("--settings")
        .arg(&inject_settings)
        .arg("-p")
        .arg(NOOP_PROMPT)
        .current_dir(&proj)
        .env_clear()
        .env("PATH", &path)
        .env("HOME", root_path)
        .env("CLAUDE_CONFIG_DIR", &cfg)
        .env("TERM", "dumb")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;

    let confidence = watch_probe(
        &mut child,
        &crawmux_marker,
        &sentinel_marker,
        params.timeout,
    );
    // `root` drops here → the throwaway env is removed.
    drop(root);
    Ok(confidence)
}

/// Write the shared 0700 `#!/bin/sh` marker script. It creates the file named by
/// its first argument using only shell builtins (`: > "$1"`), so it needs no
/// external command and is unaffected by a stripped `PATH`.
fn write_marker_script(script: &Path) -> io::Result<()> {
    fs::write(script, "#!/bin/sh\n: > \"$1\"\n")?;
    fs::set_permissions(script, fs::Permissions::from_mode(0o700))
}

/// The full Claude settings shape installing a single synchronous exec-form marker
/// hook (running `script <marker>`) on `SessionStart` **and** `UserPromptSubmit`
/// (belt-and-suspenders: at least one fires in headless `-p` mode). Serialized to
/// bytes for writing.
fn hook_settings_bytes(script: &Path, marker: &Path) -> io::Result<Vec<u8>> {
    // A non-UTF8 path cannot be a JSON string; funnel it to an error (the caller
    // maps it to Inconclusive) rather than letting `serde_json::json!`'s internal
    // `unwrap` panic — this module must never panic.
    let script = utf8_path(script)?;
    let marker = utf8_path(marker)?;
    // AIDEV-NOTE: exec-form (`command` + `args`) — Claude 2.1.197 passes `args`
    // to argv verbatim (never a shell parser, §13). Synchronous (no `async`) so the
    // marker write completes before the process exits and is observable.
    let handler = serde_json::json!({
        "type": "command",
        "command": script,
        "args": [marker],
        "timeout": HOOK_TIMEOUT_SECS,
    });
    let group = serde_json::json!({ "hooks": [handler] });
    let settings = serde_json::json!({
        "hooks": {
            "SessionStart": [group],
            "UserPromptSubmit": [group],
        }
    });
    serde_json::to_vec(&settings).map_err(io::Error::from)
}

/// A path as UTF-8, or an `InvalidData` error (the probe funnels this to
/// `Inconclusive` — a non-UTF8 path cannot be a JSON string, and this module must
/// never panic).
fn utf8_path(p: &Path) -> io::Result<&str> {
    p.to_str()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "probe path is not UTF-8"))
}

/// Watch `child` and the two marker files up to `timeout`, killing + reaping as
/// soon as the answer is known:
/// - **both** markers exist ⇒ [`MergeConfidence::Verified`] (killed before Claude
///   can reach a model turn — no billable call, any platform);
/// - natural exit ⇒ classify whatever markers exist (they are final once the
///   synchronous SessionStart hooks have run);
/// - the crawmux marker fired without the sentinel past [`SENTINEL_GRACE`], a
///   timeout, or a wait error ⇒ [`MergeConfidence::Inconclusive`] (never a
///   conclusive, cacheable `NotMerged` from a partially-written / raced probe).
fn watch_probe(
    child: &mut Child,
    crawmux_marker: &Path,
    sentinel_marker: &Path,
    timeout: Duration,
) -> MergeConfidence {
    // `checked_add` keeps the unconditional "never panics" contract even for an
    // absurd `Duration::MAX` (a realistic caller passes DEFAULT_PROBE_TIMEOUT).
    let deadline = Instant::now()
        .checked_add(timeout)
        .unwrap_or_else(|| Instant::now() + DEFAULT_PROBE_TIMEOUT);
    let mut crawmux_first: Option<Instant> = None;
    loop {
        let crawmux = crawmux_marker.exists();
        let sentinel = sentinel_marker.exists();
        if crawmux && sentinel {
            reap(child);
            return MergeConfidence::Verified;
        }
        if crawmux {
            let first = *crawmux_first.get_or_insert_with(Instant::now);
            if first.elapsed() >= SENTINEL_GRACE {
                reap(child);
                return MergeConfidence::Inconclusive;
            }
        }
        match child.try_wait() {
            // Natural exit: the synchronous SessionStart hooks have run, so the
            // markers are final — classify them (both→Verified, crawmux-only→
            // NotMerged, none→Inconclusive).
            Ok(Some(_)) => {
                return classify_markers(crawmux_marker.exists(), sentinel_marker.exists());
            }
            Ok(None) => {}
            Err(_) => {
                reap(child);
                return MergeConfidence::Inconclusive;
            }
        }
        if Instant::now() >= deadline {
            reap(child);
            return MergeConfidence::Inconclusive;
        }
        std::thread::sleep(POLL_INTERVAL);
    }
}

/// SIGKILL + reap `child` (no zombie); already-exited is fine.
fn reap(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}

// ---- cache -------------------------------------------------------------------

/// The cache key: the probe result is valid only while all three are unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProbeKey {
    /// The installed `claude --version` line (verbatim, trimmed).
    pub claude_version: String,
    /// This crawmux build's version.
    pub crawmux_version: String,
    /// A content fingerprint of the resolved user+project settings files.
    pub settings_fingerprint: String,
}

/// The on-disk cache record (the key + a **conclusive** confidence).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct CacheRecord {
    #[serde(flatten)]
    key: ProbeKey,
    confidence: MergeConfidence,
}

/// Compute the cache key for `claude_bin` + the given resolved settings files.
/// Fails only if `claude --version` cannot be run (⇒ the caller runs uncached).
pub fn probe_key(claude_bin: &Path, settings_paths: &[PathBuf]) -> io::Result<ProbeKey> {
    Ok(ProbeKey {
        claude_version: claude_version(claude_bin)?,
        crawmux_version: env!("CARGO_PKG_VERSION").to_string(),
        settings_fingerprint: settings_fingerprint(settings_paths),
    })
}

/// Run `claude --version` (free — no API call) and return its trimmed first line.
/// Fully bounded in **both time and bytes** with **no worker thread**: stdout is
/// set non-blocking and read on the calling thread until the first newline (the
/// version is line 1), [`VERSION_READ_CAP`] bytes, EOF, or [`VERSION_TIMEOUT`].
/// So neither a hung child nor a lingering grandchild that inherited the stdout
/// pipe (EOF never arrives) can block `run` or leak a thread — repeated launches
/// return promptly (the line is read on the first chunk) rather than re-timing-out
/// and accumulating blocked readers. The child is always killed + reaped; success
/// is judged by a non-empty version line (the child is killed, so the exit status
/// is not consulted).
fn claude_version(claude_bin: &Path) -> io::Result<String> {
    let mut child = Command::new(claude_bin)
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()?;
    let line = read_version_line(&mut child);
    // Always stop + reap the direct child (bounded after SIGKILL).
    let _ = child.kill();
    let _ = child.wait();
    line
}

/// Read the first line of `child`'s (piped) stdout, non-blocking and bounded.
fn read_version_line(child: &mut Child) -> io::Result<String> {
    use std::os::unix::io::AsRawFd;
    let mut stdout = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::other("claude --version: no stdout pipe"))?;
    // Non-blocking, so a read never waits for EOF: a lingering pipe holder cannot
    // stall us, and we stop the instant the version line (line 1) is in hand.
    let fd = stdout.as_raw_fd();
    let cur = nix::fcntl::fcntl(fd, nix::fcntl::FcntlArg::F_GETFL).map_err(io::Error::from)?;
    let flags = nix::fcntl::OFlag::from_bits_truncate(cur) | nix::fcntl::OFlag::O_NONBLOCK;
    nix::fcntl::fcntl(fd, nix::fcntl::FcntlArg::F_SETFL(flags)).map_err(io::Error::from)?;

    let deadline = Instant::now()
        .checked_add(VERSION_TIMEOUT)
        .unwrap_or_else(|| Instant::now() + Duration::from_secs(1));
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        match stdout.read(&mut chunk) {
            Ok(0) => break, // EOF
            Ok(n) => {
                buf.extend_from_slice(&chunk[..n]);
                if buf.contains(&b'\n') || buf.len() as u64 >= VERSION_READ_CAP {
                    break;
                }
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                if Instant::now() >= deadline {
                    break;
                }
                std::thread::sleep(POLL_INTERVAL);
            }
            // Fall through to the deadline check (never defer it on an EINTR storm).
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
        if Instant::now() >= deadline {
            break;
        }
    }
    let s = String::from_utf8_lossy(&buf);
    let line = s.lines().next().unwrap_or("").trim();
    if line.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "claude --version produced no output",
        ));
    }
    Ok(line.to_string())
}

/// A SHA-256 content fingerprint over the resolved settings files (sorted by path
/// for stability). Bounded + robust: each path is `lstat`-ed first, so a symlink /
/// FIFO / device / directory is recorded as a typed sentinel (never followed or
/// read — no block on a pipe), a regular file is read under [`SETTINGS_READ_CAP`],
/// and a missing/oversize/unreadable entry gets its own sentinel so its
/// creation/removal/edit changes the key. Mode-agnostic (a fingerprint, not trusted
/// config loading), so a group-writable `settings.json` still contributes.
fn settings_fingerprint(paths: &[PathBuf]) -> String {
    let mut sorted: Vec<&PathBuf> = paths.iter().collect();
    sorted.sort();
    let mut hasher = Sha256::new();
    for p in sorted {
        hasher.update(p.as_os_str().as_bytes());
        hasher.update([0u8]);
        fingerprint_one(&mut hasher, p);
        hasher.update([0u8]);
    }
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(digest.len() * 2);
    for b in digest {
        let _ = write!(hex, "{b:02x}");
    }
    hex
}

/// Feed one settings path into the fingerprint, bounded and never blocking.
fn fingerprint_one(hasher: &mut Sha256, p: &Path) {
    match fs::symlink_metadata(p) {
        // Only a real regular file is read (a symlink's own lstat is not a file).
        Ok(m) if m.is_file() => {
            if m.len() > SETTINGS_READ_CAP {
                hasher.update(b"\x01<oversize>");
                hasher.update(m.len().to_le_bytes());
                return;
            }
            match fs::File::open(p) {
                Ok(f) => {
                    let mut buf = Vec::new();
                    if f.take(SETTINGS_READ_CAP).read_to_end(&mut buf).is_ok() {
                        hasher.update((buf.len() as u64).to_le_bytes());
                        hasher.update(&buf);
                    } else {
                        hasher.update(b"\x02<unreadable>");
                    }
                }
                Err(_) => hasher.update(b"\x02<unreadable>"),
            }
        }
        // A symlink / FIFO / device / directory — recorded, never followed or read.
        Ok(_) => hasher.update(b"\x03<non-regular>"),
        Err(_) => hasher.update(b"\xff<absent>"),
    }
}

/// Resolve `${XDG_STATE_HOME:-~/.local/state}/crawmux` (not created here).
#[must_use]
pub fn state_dir() -> Option<PathBuf> {
    let base = match std::env::var_os("XDG_STATE_HOME") {
        Some(x) if Path::new(&x).is_absolute() => PathBuf::from(x),
        _ => {
            let home = std::env::var_os("HOME")?;
            if home.is_empty() {
                return None;
            }
            PathBuf::from(home).join(".local").join("state")
        }
    };
    Some(base.join("crawmux"))
}

/// The cache file path under a securely-ensured 0700 state dir. Best-effort
/// creates the intermediate `~/.local/state` (same-uid, RC-1 out of scope), then
/// validates + creates the `crawmux` leaf via the §13 anchor walk. `None` if the
/// state dir cannot be resolved or securely ensured (⇒ the caller runs uncached).
#[must_use]
pub fn cache_path() -> Option<PathBuf> {
    let dir = state_dir()?;
    if let Some(parent) = dir.parent() {
        // Intermediates only; the secure 0700 leaf is created by `ensure_dir`.
        let _ = fs::create_dir_all(parent);
    }
    fsval::ensure_dir(&dir).ok()?;
    Some(dir.join("merge-probe.json"))
}

/// Load a cached confidence iff the file's key matches `key`. Any read/parse
/// error or key mismatch ⇒ `None` (re-probe).
#[must_use]
pub fn load_cached(cache_file: &Path, key: &ProbeKey) -> Option<MergeConfidence> {
    let bytes = fs::read(cache_file).ok()?;
    let rec: CacheRecord = serde_json::from_slice(&bytes).ok()?;
    (rec.key == *key).then_some(rec.confidence)
}

/// Store a **conclusive** confidence for `key` (0600, atomic temp+rename).
/// `Inconclusive` is refused (it may be transient — never cache a fail). Errors
/// are non-fatal to the caller (caching is an optimization).
pub fn store_cached(
    cache_file: &Path,
    key: &ProbeKey,
    confidence: MergeConfidence,
) -> io::Result<()> {
    if confidence == MergeConfidence::Inconclusive {
        return Ok(());
    }
    let rec = CacheRecord {
        key: key.clone(),
        confidence,
    };
    let bytes = serde_json::to_vec_pretty(&rec).map_err(io::Error::from)?;
    let dir = cache_file
        .parent()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "cache file has no parent"))?;
    let tmp = dir.join(format!(".merge-probe.{}.tmp", std::process::id()));
    // Create 0600 up-front (before writing any bytes).
    {
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&tmp)?;
        io::Write::write_all(&mut f, &bytes)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, cache_file).inspect_err(|_| {
        let _ = fs::remove_file(&tmp);
    })
}

/// Return the cached merge confidence, or run + cache a fresh probe when the key
/// changed (or there is no valid cache entry). `Inconclusive` results are returned
/// but not cached. `cache_file`/`key` are `None` when caching is unavailable
/// (unresolved state dir or unrunnable `claude --version`) ⇒ probe every time.
#[must_use]
pub fn cached_or_probe(
    params: &ProbeParams,
    settings_paths: &[PathBuf],
    cache_file: Option<&Path>,
) -> MergeConfidence {
    let key = match (cache_file, probe_key(params.claude_bin, settings_paths)) {
        (Some(cf), Ok(key)) => {
            if let Some(hit) = load_cached(cf, &key) {
                return hit;
            }
            Some((cf, key))
        }
        _ => None,
    };
    let confidence = run_probe(params);
    if let Some((cf, key)) = key {
        if let Err(e) = store_cached(cf, &key, confidence) {
            tracing::debug!(error = %e, "could not cache merge-probe result");
        }
    }
    confidence
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp_0700() -> tempfile::TempDir {
        let d = tempfile::tempdir().expect("tempdir");
        fs::set_permissions(d.path(), fs::Permissions::from_mode(0o700)).unwrap();
        d
    }

    // ---- pure decision ----

    #[test]
    fn choose_delivery_matrix() {
        use HookDelivery::*;
        use MergeConfidence::*;
        assert_eq!(choose_delivery(Verified, false), PerInvocation);
        assert_eq!(choose_delivery(Verified, true), PerInvocation);
        assert_eq!(choose_delivery(NotMerged, true), GlobalBundle);
        assert_eq!(choose_delivery(NotMerged, false), Degraded);
        assert_eq!(choose_delivery(Inconclusive, true), GlobalBundle);
        assert_eq!(choose_delivery(Inconclusive, false), Degraded);
    }

    #[test]
    fn classify_markers_semantics() {
        use MergeConfidence::*;
        assert_eq!(classify_markers(true, true), Verified);
        assert_eq!(classify_markers(true, false), NotMerged);
        assert_eq!(classify_markers(false, true), Inconclusive);
        assert_eq!(classify_markers(false, false), Inconclusive);
    }

    // ---- cache roundtrip ----

    fn key(v: &str, fp: &str) -> ProbeKey {
        ProbeKey {
            claude_version: v.into(),
            crawmux_version: "test".into(),
            settings_fingerprint: fp.into(),
        }
    }

    #[test]
    fn cache_roundtrips_and_keys_are_enforced() {
        let d = tmp_0700();
        let cf = d.path().join("merge-probe.json");
        let k = key("2.1.197", "abc");
        assert!(load_cached(&cf, &k).is_none(), "empty cache misses");
        store_cached(&cf, &k, MergeConfidence::Verified).unwrap();
        assert_eq!(load_cached(&cf, &k), Some(MergeConfidence::Verified));
        // The file is 0600.
        let mode = fs::metadata(&cf).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "cache file must be 0600");
        // A different key (any component) misses.
        assert!(load_cached(&cf, &key("2.1.198", "abc")).is_none());
        assert!(load_cached(&cf, &key("2.1.197", "def")).is_none());
    }

    #[test]
    fn inconclusive_is_never_cached() {
        let d = tmp_0700();
        let cf = d.path().join("merge-probe.json");
        let k = key("2.1.197", "abc");
        store_cached(&cf, &k, MergeConfidence::Inconclusive).unwrap();
        assert!(!cf.exists(), "an inconclusive result must not be persisted");
    }

    #[test]
    fn store_overwrites_stale_entry() {
        let d = tmp_0700();
        let cf = d.path().join("merge-probe.json");
        store_cached(&cf, &key("v1", "a"), MergeConfidence::NotMerged).unwrap();
        store_cached(&cf, &key("v2", "b"), MergeConfidence::Verified).unwrap();
        assert!(load_cached(&cf, &key("v1", "a")).is_none());
        assert_eq!(
            load_cached(&cf, &key("v2", "b")),
            Some(MergeConfidence::Verified)
        );
    }

    // ---- fingerprint ----

    #[test]
    fn fingerprint_changes_with_content_and_presence() {
        let d = tmp_0700();
        let a = d.path().join("settings.json");
        let b = d.path().join("proj.json");
        fs::write(&a, b"{}").unwrap();
        let paths = vec![a.clone(), b.clone()];
        let f_absent_b = settings_fingerprint(&paths);
        fs::write(&b, b"{}").unwrap();
        let f_present_b = settings_fingerprint(&paths);
        assert_ne!(f_absent_b, f_present_b, "creating a file changes the key");
        fs::write(&a, b"{\"x\":1}").unwrap();
        let f_edited_a = settings_fingerprint(&paths);
        assert_ne!(f_present_b, f_edited_a, "editing content changes the key");
        // Stable when nothing changes.
        assert_eq!(f_edited_a, settings_fingerprint(&paths));
    }

    // ---- probe against a stub `claude` (no real binary / API) ----

    /// Write an executable stub `claude` that emulates the merge behavior without
    /// any API call. It answers `--version` (so the cache key can be built), then
    /// runs each SessionStart hook `command` (with its `args`) from the flag
    /// `--settings` always, and from `CLAUDE_CONFIG_DIR/settings.json` only in
    /// `merge` mode — reproducing which markers a real merge/replace would write.
    /// In `partial` mode it writes only the crawmux (flag) marker then blocks,
    /// modelling a hang after a partial hook phase (grace/timeout path).
    fn write_stub_claude(path: &Path, mode: &str) {
        let script = format!(
            "#!/usr/bin/env python3\n\
             import json,os,subprocess,sys,time\n\
             if '--version' in sys.argv:\n\
             \x20   print('stub-claude 9.9.9'); sys.exit(0)\n\
             def run(f):\n\
             \x20   try: d=json.load(open(f))\n\
             \x20   except Exception: return\n\
             \x20   for g in d.get('hooks',{{}}).get('SessionStart',[]):\n\
             \x20       for h in g.get('hooks',[]):\n\
             \x20           subprocess.run([h['command'],*h.get('args',[])])\n\
             s=sys.argv[sys.argv.index('--settings')+1]\n\
             run(s)\n\
             if '{mode}'=='merge':\n\
             \x20   cd=os.environ.get('CLAUDE_CONFIG_DIR')\n\
             \x20   if cd: run(os.path.join(cd,'settings.json'))\n\
             if '{mode}'=='partial':\n\
             \x20   time.sleep(30)\n\
             sys.exit(1)\n"
        );
        fs::write(path, script).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn probe_reports_verified_when_stub_merges() {
        let base = tmp_0700();
        let stub = base.path().join("claude");
        write_stub_claude(&stub, "merge");
        let c = run_probe(&ProbeParams {
            claude_bin: &stub,
            work_base: base.path(),
            timeout: Duration::from_secs(10),
        });
        assert_eq!(c, MergeConfidence::Verified);
    }

    #[test]
    fn probe_reports_not_merged_when_stub_replaces() {
        let base = tmp_0700();
        let stub = base.path().join("claude");
        write_stub_claude(&stub, "replace");
        let c = run_probe(&ProbeParams {
            claude_bin: &stub,
            work_base: base.path(),
            timeout: Duration::from_secs(10),
        });
        assert_eq!(c, MergeConfidence::NotMerged);
    }

    #[test]
    fn probe_is_inconclusive_when_binary_is_missing() {
        let base = tmp_0700();
        let missing = base.path().join("does-not-exist");
        let c = run_probe(&ProbeParams {
            claude_bin: &missing,
            work_base: base.path(),
            timeout: Duration::from_secs(2),
        });
        assert_eq!(c, MergeConfidence::Inconclusive);
    }

    #[test]
    fn probe_partial_marker_then_hang_is_inconclusive() {
        // The crawmux marker fires but the sentinel never does and the child hangs
        // (models a Keychain-authenticated / slow session). watch_probe must NOT
        // conclude a cacheable NotMerged from the partial state: it stops at the
        // sentinel grace and returns Inconclusive. (Regression for the Codex MAJOR
        // "timeout after one marker becomes a cached replace".)
        let base = tmp_0700();
        let stub = base.path().join("claude");
        write_stub_claude(&stub, "partial");
        let c = run_probe(&ProbeParams {
            claude_bin: &stub,
            work_base: base.path(),
            timeout: Duration::from_secs(30), // long: the grace, not the deadline, fires
        });
        assert_eq!(c, MergeConfidence::Inconclusive);
    }

    // ---- cache short-circuit (the §8.3 "does not run on every launch" promise) ----

    #[test]
    fn cached_or_probe_short_circuits_on_hit_and_reprobes_on_key_change() {
        let base = tmp_0700();
        let stub = base.path().join("claude");
        write_stub_claude(&stub, "replace"); // a fresh probe would yield NotMerged
        let cachedir = tmp_0700();
        let cf = cachedir.path().join("merge-probe.json");
        let settings = base.path().join("settings.json");
        fs::write(&settings, b"{}").unwrap();
        let paths = vec![settings.clone()];
        let params = ProbeParams {
            claude_bin: &stub,
            work_base: base.path(),
            timeout: Duration::from_secs(10),
        };

        // Prime the cache with Verified for the CURRENT key, then a hit must return
        // Verified WITHOUT running the (replace) probe.
        let k = probe_key(&stub, &paths).unwrap();
        store_cached(&cf, &k, MergeConfidence::Verified).unwrap();
        assert_eq!(
            cached_or_probe(&params, &paths, Some(&cf)),
            MergeConfidence::Verified,
            "a cache hit must short-circuit the probe"
        );

        // Changing the settings (new fingerprint) invalidates the key ⇒ re-probe ⇒
        // the replace stub's NotMerged.
        fs::write(&settings, b"{\"changed\":1}").unwrap();
        assert_eq!(
            cached_or_probe(&params, &paths, Some(&cf)),
            MergeConfidence::NotMerged,
            "a key change must re-probe"
        );
    }

    #[test]
    fn probe_leaves_no_residue() {
        let base = tmp_0700();
        let stub = base.path().join("claude");
        write_stub_claude(&stub, "merge");
        let _ = run_probe(&ProbeParams {
            claude_bin: &stub,
            work_base: base.path(),
            timeout: Duration::from_secs(10),
        });
        // Only the stub remains under the base — the throwaway probe env is gone.
        let leftover: Vec<_> = fs::read_dir(base.path())
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| e.file_name())
            .filter(|n| n != "claude")
            .collect();
        assert!(leftover.is_empty(), "probe left residue: {leftover:?}");
    }

    /// Opt-in end-to-end check against the REAL `claude` (empirical §8.3 / L112
    /// pre-stage). Ignored by default (needs the paid binary installed); run with
    /// `CRAWMUX_PROBE_CLAUDE=/path/to/claude cargo test -p crawmux-host -- --ignored
    /// real_claude`. Expects `Verified` on a merging version (2.1.197). Costs no
    /// API call: the child is killed the moment both markers resolve, before any
    /// model turn (see the module docs).
    #[test]
    #[ignore = "requires a real `claude` binary (set CRAWMUX_PROBE_CLAUDE)"]
    fn real_claude_merges() {
        let Some(bin) = std::env::var_os("CRAWMUX_PROBE_CLAUDE") else {
            eprintln!("set CRAWMUX_PROBE_CLAUDE to the claude binary path");
            return;
        };
        let base = tmp_0700();
        let c = run_probe(&ProbeParams {
            claude_bin: Path::new(&bin),
            work_base: base.path(),
            timeout: DEFAULT_PROBE_TIMEOUT,
        });
        assert_eq!(c, MergeConfidence::Verified, "expected --settings to merge");
    }
}
