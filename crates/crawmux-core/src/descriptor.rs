//! The on-disk **session descriptor** `$RT/<id>.json` (spec §4.4 step 4 / §12).
//!
//! The Session Host writes it in **two phases** — the host-identity fields before
//! spawning the child ([`write_new`]), then an atomic update filling the child
//! fields after the spawn ([`update`]) — and the Coordinator's Reconciler reads it
//! ([`read`]) to detect a dead host (a descriptor whose `(host_pid, host_start_time,
//! boot_id)` is no longer live). Writing host fields first means a host that dies
//! mid-spawn still leaves a reconcilable record.
//!
//! `argv` obeys `persist-argv` (§9.1/§13) via [`ArgvRepr`]: the argument **values**
//! are persisted only when the operator opts in; otherwise only the program
//! basename + argument count are recorded.

use std::io;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::ids::InstanceId;
use crate::process::{BootId, StartTime};
use crate::wire::{ArgvRepr, HostId};

/// File mode for the descriptor (owner-only; it lives inside the 0700 runtime dir).
const DESCRIPTOR_MODE: u32 = 0o600;

/// A session descriptor (`$RT/<id>.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Descriptor {
    /// The Session Host daemon's pid.
    pub host_pid: u32,
    /// The host's start-time token (with `host_pid`, detects pid reuse).
    pub host_start_time: StartTime,
    /// The per-boot token (identities from before a reboot are not live).
    pub boot_id: BootId,
    /// The persisted host identity.
    pub host_id: HostId,
    /// The reserved instance id.
    pub instance_id: InstanceId,
    /// The program **basename** (mirrors `HostToCoord::Register.program`).
    pub program: String,
    /// The child's working directory.
    pub cwd: String,
    /// The argv per `persist-argv` — never argument values unless opted in
    /// (§9.1/§13); also carries the basename + argc.
    pub argv_repr: ArgvRepr,
    /// The spawned child's pid (filled by the post-spawn [`update`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_pid: Option<u32>,
    /// The child's process-group id (`getpgid`; filled post-spawn).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_pgid: Option<u32>,
    /// The child's start-time token (filled post-spawn).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_start_time: Option<StartTime>,
}

impl Descriptor {
    /// A descriptor with only the host-identity fields set (child fields `None`),
    /// for the pre-spawn [`write_new`]. `program` and `argv_repr` are **both**
    /// derived from `argv` at this single boundary (program = `argv[0]`'s basename,
    /// argv_repr per `persist_argv`), so the recorded basename can never disagree
    /// with the redacted argv and a full path can never leak into `program`.
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new_host_phase(
        host_pid: u32,
        host_start_time: StartTime,
        boot_id: BootId,
        host_id: HostId,
        instance_id: InstanceId,
        argv: &[String],
        cwd: String,
        persist_argv: bool,
    ) -> Self {
        Self {
            host_pid,
            host_start_time,
            boot_id,
            host_id,
            instance_id,
            program: crate::wire::program_basename(argv),
            cwd,
            argv_repr: ArgvRepr::build(argv, persist_argv),
            child_pid: None,
            child_pgid: None,
            child_start_time: None,
        }
    }

    /// Record the spawned child's identity (the post-spawn phase).
    pub fn set_child(&mut self, pid: u32, pgid: u32, start_time: StartTime) {
        self.child_pid = Some(pid);
        self.child_pgid = Some(pgid);
        self.child_start_time = Some(start_time);
    }
}

fn json_err(e: serde_json::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e)
}

/// Write the full descriptor to a fresh `O_EXCL | O_NOFOLLOW | O_CLOEXEC`, mode-0600
/// file at `tmp` and fsync it. The temp always carries complete content, so the
/// caller can publish it atomically.
fn write_temp(tmp: &Path, descriptor: &Descriptor) -> io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true) // O_CREAT | O_EXCL
        .mode(DESCRIPTOR_MODE)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(tmp)?;
    serde_json::to_writer(&file, descriptor).map_err(json_err)?;
    file.sync_all()
}

/// Write a **new** descriptor at `path`, failing `AlreadyExists` if it already
/// exists (an id collision — a defense-in-depth check atop the Coordinator
/// reservation). The full content is written to a sibling temp first, then
/// **atomically published** via a hard link, so a reader never sees a partial
/// descriptor and the publish is all-or-nothing.
pub fn write_new(path: &Path, descriptor: &Descriptor) -> io::Result<()> {
    let tmp = temp_sibling(path);
    let _ = std::fs::remove_file(&tmp); // clear any stale temp from a prior crash
                                        // hard_link fails `AlreadyExists` if `path` exists (collision) and never
                                        // follows a symlink at `path`; on success `path` is the complete descriptor.
    let result = write_temp(&tmp, descriptor).and_then(|()| std::fs::hard_link(&tmp, path));
    // Always remove the temp — hard_link leaves it (it created a *link* at `path`),
    // and a write_temp/hard_link failure must not litter a scratch descriptor.
    let _ = std::fs::remove_file(&tmp);
    result
}

/// Atomically replace the descriptor at `path` (e.g. to fill the child fields
/// post-spawn): write a sibling temp (0600) then `rename` over `path`, so a reader
/// never sees a partially-written descriptor.
pub fn update(path: &Path, descriptor: &Descriptor) -> io::Result<()> {
    let tmp = temp_sibling(path);
    let _ = std::fs::remove_file(&tmp);
    let result = write_temp(&tmp, descriptor).and_then(|()| std::fs::rename(&tmp, path));
    // A successful rename consumed the temp (no-op here); a write_temp/rename failure
    // leaves it behind, so clean it up.
    let _ = std::fs::remove_file(&tmp);
    result
}

/// Read and parse a descriptor (`O_NOFOLLOW`).
pub fn read(path: &Path) -> io::Result<Descriptor> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)?;
    serde_json::from_reader(&file).map_err(json_err)
}

/// A sibling temp path next to `path` (same directory → same filesystem, so the
/// `rename` is atomic). Keyed on the writer's pid; the single-daemon-per-instance
/// model writes its own descriptor serially, so a per-pid temp never collides (and
/// the `O_EXCL` create would fail-safe if it somehow did).
fn temp_sibling(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(format!(".tmp.{}", std::process::id()));
    path.with_file_name(name)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn host_descriptor(argv: &[&str], persist_argv: bool) -> Descriptor {
        let argv: Vec<String> = argv.iter().map(|s| (*s).to_string()).collect();
        Descriptor::new_host_phase(
            4242,
            // StartTime/BootId have no public constructor; round-trip from JSON.
            serde_json::from_str("123456").unwrap(),
            serde_json::from_str("\"boot-xyz\"").unwrap(),
            HostId::generate(),
            InstanceId::parse("ABCDEFGH").unwrap(),
            &argv,
            "/home/op/proj".into(),
            persist_argv,
        )
    }

    #[test]
    fn two_phase_write_then_read_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ABCDEFGH.json");

        let mut d = host_descriptor(&["claude", "build"], false);
        write_new(&path, &d).unwrap();
        // Pre-spawn: child fields absent.
        let read_back = read(&path).unwrap();
        assert_eq!(read_back.child_pid, None);
        assert_eq!(read_back, d);

        // Post-spawn update.
        d.set_child(5001, 5001, serde_json::from_str("222222").unwrap());
        update(&path, &d).unwrap();
        let read_back = read(&path).unwrap();
        assert_eq!(read_back.child_pid, Some(5001));
        assert_eq!(read_back, d);
    }

    #[test]
    fn write_new_refuses_to_clobber_an_existing_descriptor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ABCDEFGH.json");
        let d = host_descriptor(&["claude"], false);
        write_new(&path, &d).unwrap();
        // A second new-write of the same id must fail (collision), not overwrite.
        let err = write_new(&path, &d).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::AlreadyExists);
    }

    #[test]
    fn descriptor_file_is_mode_0600() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ABCDEFGH.json");
        let d = host_descriptor(&["claude"], false);
        write_new(&path, &d).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "descriptor must be owner-only");
    }

    #[test]
    fn persist_argv_off_writes_no_argument_values() {
        // §18 gate: a disabled-persist descriptor carries only basename + argc.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ABCDEFGH.json");
        let d = host_descriptor(&["/usr/bin/claude", "--api-key", "SECRETVALUE"], false);
        write_new(&path, &d).unwrap();

        let raw = std::fs::read_to_string(&path).unwrap();
        assert!(
            !raw.contains("SECRETVALUE"),
            "argv values must not be on disk"
        );
        assert!(
            !raw.contains("--api-key"),
            "argv values must not be on disk"
        );
        assert!(raw.contains("claude"), "basename is recorded");
        // The redacted form records the count (3), not the values.
        match read(&path).unwrap().argv_repr {
            ArgvRepr::Redacted {
                program_basename,
                argc,
            } => {
                assert_eq!(program_basename, "claude");
                assert_eq!(argc, 3);
            }
            ArgvRepr::Full(_) => panic!("persist-argv off must be Redacted"),
        }
    }

    #[test]
    fn persist_argv_on_writes_full_argv() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ABCDEFGH.json");
        let d = host_descriptor(&["/usr/bin/claude", "--model"], true);
        write_new(&path, &d).unwrap();
        match read(&path).unwrap().argv_repr {
            ArgvRepr::Full(v) => {
                assert_eq!(
                    v,
                    vec!["/usr/bin/claude".to_string(), "--model".to_string()]
                );
            }
            ArgvRepr::Redacted { .. } => panic!("persist-argv on must be Full"),
        }
    }
}
