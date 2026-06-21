//! Host identity: the persisted `host_uuid`, its machine-fingerprint guard, and
//! the human-readable label (spec §10 / D39a).
//!
//! `host_id` is a UUID persisted under the validated state dir. Stored beside it
//! is a **hashed machine fingerprint**; on load from a *different* machine (a
//! cloned/NFS home moved to another host) the fingerprint mismatches and a fresh
//! `host_uuid` is minted + the change logged, so two machines never share a key.

use std::io;
use std::path::Path;

use uuid::Uuid;

use crate::hash::sha256_hex;
use crate::sanitize::sanitize_to_printable;
use crate::wire::HostId;

/// Max chars of a host label rendered in the dashboard (sanitized).
const HOST_LABEL_MAX: usize = 64;

/// The resolved host identity.
#[derive(Debug, Clone)]
pub struct HostIdentity {
    /// The stable host key.
    pub host_id: HostId,
    /// Human-readable label (operator override, else the sanitized hostname).
    pub host_label: String,
    /// How this identity was obtained (for logging).
    pub outcome: IdOutcome,
}

/// How [`HostIdentity::load_or_create`] resolved the `host_uuid`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdOutcome {
    /// An existing `host_uuid` whose fingerprint still matches this machine.
    Loaded,
    /// No prior file — a fresh `host_uuid` was created.
    Created,
    /// The stored fingerprint did not match this machine (cloned/moved home) —
    /// a fresh `host_uuid` replaced it. The caller should log this.
    RegeneratedDifferentMachine,
}

impl HostIdentity {
    /// Load the persisted host identity from `state_dir` (which must already be a
    /// validated 0700 dir, see [`crate::fsval`]), creating or regenerating the
    /// `host_uuid` as needed. `label_override` (config `host_label`) wins over the
    /// system hostname.
    pub fn load_or_create(
        state_dir: &Path,
        label_override: Option<&str>,
    ) -> io::Result<HostIdentity> {
        let fingerprint = machine_fingerprint();
        let path = state_dir.join("host_id");

        let (uuid, outcome) = match read_persisted(&path) {
            Some((uuid, stored_fp)) if stored_fp == fingerprint => (uuid, IdOutcome::Loaded),
            Some(_) => {
                // Present but the machine fingerprint changed → regenerate.
                let uuid = Uuid::new_v4();
                write_persisted(&path, uuid, &fingerprint, false)?;
                (uuid, IdOutcome::RegeneratedDifferentMachine)
            }
            None => {
                // Create atomically (O_EXCL). If a concurrent first-run beat us,
                // adopt the persisted winner rather than racing last-writer-wins.
                let uuid = Uuid::new_v4();
                match write_persisted(&path, uuid, &fingerprint, true) {
                    Ok(()) => (uuid, IdOutcome::Created),
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
                        match read_persisted(&path) {
                            Some((u, fp)) if fp == fingerprint => (u, IdOutcome::Loaded),
                            Some(_) => {
                                let u = Uuid::new_v4();
                                write_persisted(&path, u, &fingerprint, false)?;
                                (u, IdOutcome::RegeneratedDifferentMachine)
                            }
                            None => {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "host_id created concurrently but is unreadable/malformed",
                                ))
                            }
                        }
                    }
                    Err(e) => return Err(e),
                }
            }
        };

        let host_label = label_override
            .map(|s| sanitize_to_printable(s, HOST_LABEL_MAX))
            .unwrap_or_else(hostname_label);

        Ok(HostIdentity {
            host_id: HostId::from_uuid(uuid),
            host_label,
            outcome,
        })
    }
}

/// The persisted file is two text lines: `<uuid>` then `<fingerprint-hex>`. A
/// malformed/symlinked/unreadable file parses to `None` → treated as missing.
fn read_persisted(path: &Path) -> Option<(Uuid, String)> {
    use std::io::Read;
    use std::os::unix::fs::OpenOptionsExt;

    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .ok()?;
    let mut s = String::new();
    f.read_to_string(&mut s).ok()?;
    let mut lines = s.lines();
    let uuid = Uuid::parse_str(lines.next()?.trim()).ok()?;
    let fp = lines.next()?.trim().to_string();
    // Strict: the fingerprint must be a 64-char SHA-256 hex (our own format).
    if fp.len() != 64 || !fp.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some((uuid, fp))
}

/// Write the identity file `O_NOFOLLOW`, mode 0600 (a symlink at the path fails
/// the write, fail-closed). The enclosing dir is already validated. When
/// `exclusive`, uses `O_CREAT|O_EXCL` so a concurrent first-run loses with
/// `AlreadyExists` (the caller then adopts the winner); otherwise `O_CREAT|O_TRUNC`
/// (the regenerate path).
fn write_persisted(path: &Path, uuid: Uuid, fingerprint: &str, exclusive: bool) -> io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;

    let mut opts = std::fs::OpenOptions::new();
    opts.write(true)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC);
    if exclusive {
        opts.create_new(true); // O_CREAT|O_EXCL
    } else {
        opts.create(true).truncate(true); // O_CREAT|O_TRUNC
    }
    let mut f = opts.open(path)?;
    write!(f, "{uuid}\n{fingerprint}\n")?;
    f.sync_all()
}

/// A stable per-machine fingerprint, **hashed** so the raw machine-id is never
/// stored (§10/D39a). Prefers `/etc/machine-id` (systemd), then the D-Bus
/// machine-id, then the hostname (a weaker fallback — e.g. macOS, where there is
/// no machine-id file).
fn machine_fingerprint() -> String {
    let raw = read_nonempty(Path::new("/etc/machine-id"))
        .or_else(|| read_nonempty(Path::new("/var/lib/dbus/machine-id")))
        .unwrap_or_else(|| format!("hostname:{}", raw_hostname()));
    sha256_hex(raw.as_bytes())
}

/// Read a file as a trimmed string, returning `None` if missing, unreadable, or
/// **empty/whitespace**. The empty check matters: an existing-but-empty
/// `/etc/machine-id` (an uninitialized image / cloned VM before first boot) must
/// NOT collapse to the well-known `sha256("")` digest shared by every such host
/// — it falls through to the next source instead.
fn read_nonempty(path: &Path) -> Option<String> {
    let s = std::fs::read_to_string(path).ok()?;
    let t = s.trim();
    if t.is_empty() {
        None
    } else {
        Some(t.to_string())
    }
}

/// The raw system hostname (unsanitized), for fingerprint input.
fn raw_hostname() -> String {
    nix::unistd::gethostname()
        .ok()
        .and_then(|o| o.into_string().ok())
        .unwrap_or_else(|| "unknown-host".to_string())
}

/// The sanitized hostname for display as the host label.
fn hostname_label() -> String {
    sanitize_to_printable(&raw_hostname(), HOST_LABEL_MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};
    use std::path::PathBuf;

    fn tmpdir(tag: &str) -> PathBuf {
        let base = std::env::var_os("XDG_RUNTIME_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(std::env::temp_dir);
        let d = base.join(format!("crawmux-hostid-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o700)).unwrap();
        d
    }

    #[test]
    fn create_then_load_is_stable() {
        let d = tmpdir("stable");
        let a = HostIdentity::load_or_create(&d, None).unwrap();
        assert_eq!(a.outcome, IdOutcome::Created);
        // The file is mode 0600.
        let meta = std::fs::metadata(d.join("host_id")).unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        // A second load returns the SAME uuid (fingerprint matches this machine).
        let b = HostIdentity::load_or_create(&d, None).unwrap();
        assert_eq!(b.outcome, IdOutcome::Loaded);
        assert_eq!(a.host_id, b.host_id);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn fingerprint_mismatch_regenerates() {
        let d = tmpdir("regen");
        let a = HostIdentity::load_or_create(&d, None).unwrap();
        // Simulate a cloned home moved to a different machine: a valid-format
        // (64-hex) but DIFFERENT fingerprint, keeping the same uuid.
        std::fs::write(
            d.join("host_id"),
            format!("{}\n{}\n", a.host_id.as_uuid(), "0".repeat(64)),
        )
        .unwrap();
        let b = HostIdentity::load_or_create(&d, None).unwrap();
        assert_eq!(b.outcome, IdOutcome::RegeneratedDifferentMachine);
        assert_ne!(
            a.host_id, b.host_id,
            "a different machine gets a fresh uuid"
        );
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn label_override_is_sanitized() {
        let d = tmpdir("label");
        let id = HostIdentity::load_or_create(&d, Some("my\u{1b}[31mhost")).unwrap();
        assert_eq!(id.host_label, "my[31mhost", "escape stripped");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn symlinked_identity_file_is_not_followed() {
        let d = tmpdir("sym");
        let real = d.join("real");
        std::fs::write(&real, "x").unwrap();
        let link = d.join("host_id");
        symlink(&real, &link).unwrap();
        // read O_NOFOLLOW → None (treated as missing); write O_NOFOLLOW over the
        // symlink fails → load_or_create errors (fail closed).
        assert!(HostIdentity::load_or_create(&d, None).is_err());
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn read_nonempty_rejects_empty_and_whitespace() {
        let d = tmpdir("nonempty");
        let empty = d.join("empty");
        std::fs::write(&empty, "   \n\t").unwrap();
        assert_eq!(read_nonempty(&empty), None, "empty/whitespace → None");
        let full = d.join("full");
        std::fs::write(&full, "  abc123  \n").unwrap();
        assert_eq!(read_nonempty(&full), Some("abc123".to_string()));
        assert_eq!(read_nonempty(&d.join("missing")), None);
        let _ = std::fs::remove_dir_all(&d);
    }

    #[test]
    fn fingerprint_is_hashed_not_raw() {
        // The fingerprint is a 64-char hex SHA-256, never the raw machine-id.
        let fp = machine_fingerprint();
        assert_eq!(fp.len(), 64);
        assert!(fp.bytes().all(|c| c.is_ascii_hexdigit()));
    }
}
