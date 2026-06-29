//! Secure filesystem validation (spec §13, SEC-1/SEC-R3/SEC-r5).
//!
//! The runtime, state (persistence) and config roots are protected by a
//! **per-component `O_NOFOLLOW` anchor walk**: starting from `/`, each path
//! component is opened relative to its parent's directory descriptor with
//! `O_NOFOLLOW | O_DIRECTORY`, so a symlink anywhere in the chain fails the open
//! (defeating a symlink-swap / TOCTOU attack). The target must be a real
//! directory owned by `geteuid()` with mode `0700`; ancestors must be
//! root-or-euid-owned and not group/other-writable. Everything **fails closed**.
//!
//! [`ensure_dir`] creates the leaf with `mkdirat` **relative to the validated
//! parent fd**, so creation never follows a symlink and re-uses the same
//! anti-TOCTOU walk. The same-uid actor is out of scope (RC-1, §13).
//!
//! Unix-only (v1 is a single Unix host); the module is `#[cfg(unix)]`-gated.
#![cfg(unix)]

use std::ffi::OsStr;
use std::fmt;
use std::os::fd::AsRawFd;
use std::path::{Component, Path};

use nix::dir::Dir;
use nix::fcntl::OFlag;
use nix::sys::stat::{fstat, mkdirat, umask, FileStat, Mode};
use nix::unistd::geteuid;

/// Flags for opening a directory component without following symlinks.
fn dir_open_flags() -> OFlag {
    OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC
}

/// The current effective uid — a safe wrapper over `geteuid()` for callers (e.g.
/// the viewer's `#![forbid(unsafe_code)]` attach-path re-validation, §13 SEC-r7)
/// that need to compare a file owner against the operator without depending on
/// `nix`/`libc` directly.
#[must_use]
pub fn effective_uid() -> u32 {
    geteuid().as_raw()
}

/// Why a path failed secure validation. All variants are fail-closed.
#[derive(Debug)]
pub enum FsError {
    /// The path was not absolute.
    NotAbsolute,
    /// The path had a `..`/prefix component, or was just `/`.
    NonCanonical,
    /// Opening a component failed (it was a symlink, missing, or not a dir).
    Open {
        component: String,
        source: nix::Error,
    },
    /// `stat` on a component failed.
    Stat(nix::Error),
    /// The target directory is not owned by the effective uid.
    TargetNotOwned { uid: u32 },
    /// The target directory's mode is not exactly 0700.
    TargetMode { mode: u32 },
    /// An ancestor is owned by neither root nor the effective uid.
    AncestorOwner { component: String, uid: u32 },
    /// An ancestor is group- or other-writable.
    AncestorWritable { component: String, mode: u32 },
    /// Creating the directory failed.
    Create(nix::Error),
}

impl fmt::Display for FsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotAbsolute => write!(f, "path is not absolute"),
            Self::NonCanonical => {
                write!(f, "path has a `..`/prefix component or is the bare root")
            }
            Self::Open { component, source } => write!(
                f,
                "cannot open component {component:?} (symlink/missing/not-a-dir): {source}"
            ),
            Self::Stat(e) => write!(f, "stat failed: {e}"),
            Self::TargetNotOwned { uid } => {
                write!(
                    f,
                    "target directory is owned by uid {uid}, not the current euid"
                )
            }
            Self::TargetMode { mode } => {
                write!(f, "target directory mode is {mode:#o}, expected 0700")
            }
            Self::AncestorOwner { component, uid } => {
                write!(
                    f,
                    "ancestor {component:?} is owned by uid {uid} (not root or euid)"
                )
            }
            Self::AncestorWritable { component, mode } => {
                write!(
                    f,
                    "ancestor {component:?} is group/other-writable (mode {mode:#o})"
                )
            }
            Self::Create(e) => write!(f, "directory creation failed: {e}"),
        }
    }
}

impl std::error::Error for FsError {}

/// Split an absolute path into its normal components, rejecting `..`/prefix
/// components and the bare root.
///
/// Note: `Path::components()` already collapses interior `.` (and trailing
/// slashes / repeated separators), so a literal `.` never reaches here; `..` is
/// preserved and rejected (it could escape the anchor-relative chain).
fn normal_components(path: &Path) -> Result<Vec<&OsStr>, FsError> {
    if !path.is_absolute() {
        return Err(FsError::NotAbsolute);
    }
    let mut out = Vec::new();
    for c in path.components() {
        match c {
            Component::RootDir => {}
            Component::Normal(s) => out.push(s),
            // `..`/Windows-prefix would let the walk escape the anchor chain.
            Component::ParentDir | Component::CurDir | Component::Prefix(_) => {
                return Err(FsError::NonCanonical)
            }
        }
    }
    if out.is_empty() {
        return Err(FsError::NonCanonical);
    }
    Ok(out)
}

/// `st_mode` is `u32` on Linux but `u16` on macOS; widen and mask to the
/// permission bits.
fn perm_bits(st: &FileStat) -> u32 {
    #[allow(clippy::useless_conversion)]
    {
        u32::from(st.st_mode) & 0o777
    }
}

/// Check one walked node against the ancestor (or, if `is_target`, the 0700
/// target) invariant.
fn check_node(st: &FileStat, is_target: bool, euid: u32, comp: &OsStr) -> Result<(), FsError> {
    let mode = perm_bits(st);
    let uid = st.st_uid;
    if is_target {
        if uid != euid {
            return Err(FsError::TargetNotOwned { uid });
        }
        if mode != 0o700 {
            return Err(FsError::TargetMode { mode });
        }
    } else {
        if uid != 0 && uid != euid {
            return Err(FsError::AncestorOwner {
                component: comp.to_string_lossy().into_owned(),
                uid,
            });
        }
        if mode & 0o022 != 0 {
            return Err(FsError::AncestorWritable {
                component: comp.to_string_lossy().into_owned(),
                mode,
            });
        }
    }
    Ok(())
}

/// Open the `/` anchor directory.
fn open_root() -> Result<Dir, FsError> {
    Dir::open(Path::new("/"), dir_open_flags(), Mode::empty()).map_err(|e| FsError::Open {
        component: "/".into(),
        source: e,
    })
}

/// Open `comp` relative to `parent`, never following a symlink.
fn open_child(parent: &Dir, comp: &OsStr) -> Result<Dir, FsError> {
    Dir::openat(
        Some(parent.as_raw_fd()),
        comp,
        dir_open_flags(),
        Mode::empty(),
    )
    .map_err(|e| FsError::Open {
        component: comp.to_string_lossy().into_owned(),
        source: e,
    })
}

/// Walk `comps` from `/`, validating each as an ancestor, plus the last as the
/// 0700 target when `target_last`. Returns the open [`Dir`] on the final node.
fn walk(comps: &[&OsStr], target_last: bool) -> Result<Dir, FsError> {
    let euid = geteuid().as_raw();
    let mut cur = open_root()?;
    let last = comps.len().saturating_sub(1);
    for (i, comp) in comps.iter().enumerate() {
        let child = open_child(&cur, comp)?;
        let st = fstat(child.as_raw_fd()).map_err(FsError::Stat)?;
        check_node(&st, target_last && i == last, euid, comp)?;
        cur = child;
    }
    Ok(cur)
}

/// Validate `path` per §13 and return the open [`Dir`] on the validated target,
/// so a caller can operate on the already-validated descriptor (no re-resolution
/// TOCTOU). Fails closed on any deviation.
pub fn validate_dir(path: &Path) -> Result<Dir, FsError> {
    let comps = normal_components(path)?;
    walk(&comps, true)
}

/// Create-if-missing then validate `path` (the standard "ensure a secure root"
/// entry point). The path is fully validated **before** any side effect, the
/// leaf is created with `mkdirat` relative to the validated parent fd (never
/// following a symlink), and the result is re-validated as the 0700 target.
///
/// AIDEV-NOTE: `umask` is process-global and not thread-safe; the §4.5 startup
/// sequence is single-threaded (pre-tokio), which is the only place this runs.
pub fn ensure_dir(path: &Path) -> Result<Dir, FsError> {
    let comps = normal_components(path)?; // reject a bad path before any mkdir
    let euid = geteuid().as_raw();
    let (leaf, ancestors) = comps.split_last().expect("non-empty (checked above)");

    // Walk to (and validate) the parent — every ancestor as a secure ancestor.
    let parent = walk(ancestors, false)?;

    // Create the leaf relative to the validated parent fd. Temporarily clear
    // group/other from umask so mkdir(0700) yields exactly 0700 regardless of
    // the inherited umask (0700 has no group/other bits to be reduced).
    let old = umask(Mode::from_bits_truncate(0o077));
    let res = mkdirat(
        Some(parent.as_raw_fd()),
        *leaf,
        Mode::from_bits_truncate(0o700),
    );
    umask(old);
    match res {
        Ok(()) => {}
        // Pre-existing is fine; the re-validation below enforces the invariant.
        Err(nix::errno::Errno::EEXIST) => {}
        Err(e) => return Err(FsError::Create(e)),
    }

    // Re-open the leaf O_NOFOLLOW relative to the parent + validate as target.
    let leaf_dir = open_child(&parent, leaf)?;
    let st = fstat(leaf_dir.as_raw_fd()).map_err(FsError::Stat)?;
    check_node(&st, true, euid, leaf)?;
    Ok(leaf_dir)
}

/// Open a config FILE safely (§13 SEC-r5): `O_NOFOLLOW` (never follow a symlink
/// into a tampered file) and **ignored if group/other-writable**. Returns the
/// open file if it is safe to read, or `None` to ignore it (symlink, missing,
/// unreadable, or group/other-writable) — a tampered config must not silently
/// redirect sockets/paths.
pub fn open_config_file(path: &Path) -> Option<std::fs::File> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    let f = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .ok()?;
    let meta = f.metadata().ok()?;
    if meta.permissions().mode() & 0o022 != 0 {
        // Group/other-writable → ignore (a third party could rewrite it).
        return None;
    }
    Some(f)
}

/// Classify a Linux `statfs` `f_type` magic (per `include/uapi/linux/magic.h`)
/// as a network filesystem, or `None` if local/unknown. Takes the magic already
/// normalized to its 32-bit pattern (`f_type as u32`), robust regardless of the
/// platform `fs_type_t` width/sign.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn classify_network_fs(magic: u32) -> Option<&'static str> {
    Some(match magic {
        0x6969 => "NFS",                    // NFS_SUPER_MAGIC
        0x517B => "SMB",                    // SMB_SUPER_MAGIC (legacy smbfs)
        0xFF53_4D42 => "CIFS/SMB",          // CIFS_MAGIC_NUMBER (SMB1 via cifs.ko)
        0xFE53_4D42 => "SMB2/SMB3",         // SMB2_SUPER_MAGIC
        0x0102_1997 => "9P",                // V9FS_MAGIC
        0x5346_414F | 0x6B41_4653 => "AFS", // AFS_SUPER_MAGIC / AFS_FS_MAGIC (kAFS)
        0x7375_7245 => "Coda",              // CODA_SUPER_MAGIC
        0x00C3_6400 => "Ceph",              // CEPH_SUPER_MAGIC
        _ => return None,
    })
}

/// If `path` lives on a network filesystem (NFS/SMB/CIFS/9P/AFS/Coda/Ceph),
/// return its name to warn about — there the durable 0600 files have no
/// peer-cred backstop and mode bits may not be honored (§13). `None` if local
/// (or undetectable).
#[cfg(any(target_os = "linux", target_os = "android"))]
pub fn network_fs_warning(path: &Path) -> Option<&'static str> {
    use nix::sys::statfs::statfs;
    // Normalize to the 32-bit magic pattern (the magics are 32-bit; `fs_type_t`
    // may be i32/i64/u32/u64 per target — a signed high-bit value would break a
    // `try_from`, so reinterpret the low 32 bits via `as u32`).
    let magic = statfs(path).ok()?.filesystem_type().0 as u32;
    classify_network_fs(magic)
}

// AIDEV-NOTE: macOS/BSD network-FS detection (via statfs `f_fstypename`) is not
// yet implemented; v1 dev/CI is Linux. Validate before a macOS release.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
pub fn network_fs_warning(_path: &Path) -> Option<&'static str> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::{symlink, PermissionsExt};
    use std::path::PathBuf;

    #[test]
    fn effective_uid_matches_geteuid() {
        assert_eq!(effective_uid(), geteuid().as_raw());
    }

    /// A secure 0700 base for the anchor-walk tests, or `None` to skip them.
    ///
    /// The anchor walk requires secure ancestors all the way to `/`. The system
    /// tempdir (`/tmp`, mode 1777) is group/other-writable and would fail the
    /// ancestor check, so we use `$XDG_RUNTIME_DIR` (a per-user 0700 dir) — but
    /// only if it itself validates. CI without it simply skips these tests.
    fn secure_base() -> Option<PathBuf> {
        let base = PathBuf::from(std::env::var_os("XDG_RUNTIME_DIR")?);
        validate_dir(&base).ok()?;
        Some(base)
    }

    struct Tmp {
        root: PathBuf,
    }
    impl Tmp {
        fn new(base: &Path, tag: &str) -> Self {
            let root = base.join(format!("crawmux-fsval-{tag}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&root);
            std::fs::create_dir(&root).unwrap();
            std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
            Self { root }
        }
    }
    impl Drop for Tmp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.root);
        }
    }

    macro_rules! base_or_skip {
        () => {
            match secure_base() {
                Some(b) => b,
                None => {
                    eprintln!("skip: no secure $XDG_RUNTIME_DIR for the anchor-walk test");
                    return;
                }
            }
        };
    }

    #[test]
    fn validates_a_clean_0700_dir() {
        let base = base_or_skip!();
        let t = Tmp::new(&base, "ok");
        let d = t.root.join("crawmux");
        ensure_dir(&d).expect("ensure should create + validate");
        validate_dir(&d).expect("re-validate");
    }

    #[test]
    fn ensure_dir_is_idempotent_and_0700() {
        let base = base_or_skip!();
        let t = Tmp::new(&base, "idem");
        let d = t.root.join("crawmux");
        ensure_dir(&d).unwrap();
        ensure_dir(&d).unwrap(); // tolerates the pre-existing dir
        let meta = std::fs::metadata(&d).unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o700);
    }

    #[test]
    fn rejects_group_or_other_writable_target() {
        let base = base_or_skip!();
        let t = Tmp::new(&base, "perm");
        let d = t.root.join("crawmux");
        std::fs::create_dir(&d).unwrap();
        std::fs::set_permissions(&d, std::fs::Permissions::from_mode(0o770)).unwrap();
        match validate_dir(&d) {
            Err(FsError::TargetMode { mode }) => assert_eq!(mode, 0o770),
            other => panic!("expected TargetMode, got {other:?}"),
        }
    }

    #[test]
    fn rejects_a_symlinked_final_component() {
        let base = base_or_skip!();
        let t = Tmp::new(&base, "symfinal");
        let real = t.root.join("real");
        std::fs::create_dir(&real).unwrap();
        std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o700)).unwrap();
        let link = t.root.join("link");
        symlink(&real, &link).unwrap();
        match validate_dir(&link) {
            Err(FsError::Open { .. }) => {}
            other => panic!("expected Open(symlink) error, got {other:?}"),
        }
    }

    #[test]
    fn rejects_a_symlinked_intermediate_component() {
        let base = base_or_skip!();
        let t = Tmp::new(&base, "symmid");
        let realmid = t.root.join("realmid");
        std::fs::create_dir(&realmid).unwrap();
        std::fs::set_permissions(&realmid, std::fs::Permissions::from_mode(0o700)).unwrap();
        let leaf = realmid.join("leaf");
        std::fs::create_dir(&leaf).unwrap();
        std::fs::set_permissions(&leaf, std::fs::Permissions::from_mode(0o700)).unwrap();
        let midlink = t.root.join("mid");
        symlink(&realmid, &midlink).unwrap();
        match validate_dir(&midlink.join("leaf")) {
            Err(FsError::Open { component, .. }) => assert_eq!(component, "mid"),
            other => panic!("expected Open(mid) error, got {other:?}"),
        }
    }

    #[test]
    fn ensure_dir_refuses_to_create_through_a_symlinked_parent() {
        let base = base_or_skip!();
        let t = Tmp::new(&base, "ensuresym");
        let real = t.root.join("real");
        std::fs::create_dir(&real).unwrap();
        std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o700)).unwrap();
        let link = t.root.join("link");
        symlink(&real, &link).unwrap();
        // ensure_dir of <link>/child must fail at the symlinked parent and NOT
        // create `child` inside `real`.
        let via = link.join("child");
        assert!(ensure_dir(&via).is_err());
        assert!(
            !real.join("child").exists(),
            "must not create through a symlink"
        );
    }

    #[test]
    fn rejects_non_absolute_and_dotdot() {
        assert!(matches!(
            validate_dir(Path::new("relative/path")),
            Err(FsError::NotAbsolute)
        ));
        assert!(matches!(
            validate_dir(Path::new("/a/../b")),
            Err(FsError::NonCanonical)
        ));
        assert!(matches!(
            validate_dir(Path::new("/")),
            Err(FsError::NonCanonical)
        ));
    }

    #[test]
    fn config_file_accepts_owner_only_and_rejects_writable() {
        let base = base_or_skip!();
        let t = Tmp::new(&base, "cfg");
        let ok = t.root.join("ok.toml");
        std::fs::write(&ok, b"x = 1").unwrap();
        std::fs::set_permissions(&ok, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert!(open_config_file(&ok).is_some(), "0600 config accepted");

        let writable = t.root.join("writable.toml");
        std::fs::write(&writable, b"x = 1").unwrap();
        std::fs::set_permissions(&writable, std::fs::Permissions::from_mode(0o666)).unwrap();
        assert!(
            open_config_file(&writable).is_none(),
            "writable config ignored"
        );

        assert!(open_config_file(&t.root.join("nope.toml")).is_none());
    }

    #[test]
    fn config_file_rejects_a_symlink() {
        let base = base_or_skip!();
        let t = Tmp::new(&base, "cfgsym");
        let real = t.root.join("real.toml");
        std::fs::write(&real, b"x = 1").unwrap();
        std::fs::set_permissions(&real, std::fs::Permissions::from_mode(0o600)).unwrap();
        let link = t.root.join("link.toml");
        symlink(&real, &link).unwrap();
        assert!(
            open_config_file(&link).is_none(),
            "symlinked config ignored"
        );
    }

    #[test]
    fn network_fs_warning_is_none_for_a_local_dir() {
        let base = base_or_skip!();
        // $XDG_RUNTIME_DIR is typically tmpfs (local); no warning, no panic.
        assert!(network_fs_warning(&base).is_none());
    }

    #[cfg(any(target_os = "linux", target_os = "android"))]
    #[test]
    fn classify_network_fs_covers_nfs_cifs_smb2() {
        // The magic-classification logic, testable without mounting a network FS.
        assert_eq!(classify_network_fs(0x6969), Some("NFS"));
        assert_eq!(classify_network_fs(0xFF53_4D42), Some("CIFS/SMB"));
        assert_eq!(classify_network_fs(0xFE53_4D42), Some("SMB2/SMB3"));
        assert_eq!(classify_network_fs(0x0102_1997), Some("9P"));
        // Local filesystems are not flagged: ext4 (0xEF53), tmpfs (0x01021994),
        // btrfs (0x9123683E), xfs (0x58465342).
        assert_eq!(classify_network_fs(0xEF53), None);
        assert_eq!(classify_network_fs(0x0102_1994), None);
        assert_eq!(classify_network_fs(0x9123_683E), None);
    }
}
