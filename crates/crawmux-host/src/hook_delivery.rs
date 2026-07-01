//! §8.3 **per-launch hook delivery decision** — the orchestration that composes the
//! L104 merge probe, the installed global-bundle check, and the L105 settings-shape
//! generator into a single [`HookDeliveryPlan`] the Supervisor consumes.
//!
//! The plan is decided **upstream** of the launch flow (by the `crawmux run` glue,
//! M7) and threaded into [`crate::supervisor::LaunchSpec`], so the async launch path
//! stays hermetic (it never spawns `claude`): [`decide`] runs the — cached — probe and
//! returns the plan; [`plan_from`] is the pure core (probe result + bundle state →
//! delivery + generated `--settings`).
//!
//! Delivery chain (§8.3, via [`hook_probe::choose_delivery`]):
//! - probe `Verified` ⇒ [`HookDelivery::PerInvocation`] — inject the generated
//!   `--settings` JSON ([`Source::Injected`]) for that launch only;
//! - else a **verified global bundle** ⇒ [`HookDelivery::GlobalBundle`] — the installed
//!   `crawmux init` hooks report (`--source global`); no per-invocation `--settings`;
//! - else ⇒ [`HookDelivery::Degraded`] — no hooks; status degrades to `UNKNOWN`/reaped
//!   `EXITED`, and the operator sees the `run \`crawmux init\`` hint.
//!
//! [`hook_probe::choose_delivery`]: crate::hook_probe::choose_delivery

#![cfg(unix)]

use std::io;
use std::path::{Path, PathBuf};

use crate::hook_install::{self, BundlePaths};
use crate::hook_probe::{self, HookDelivery, MergeConfidence, ProbeParams};
use crate::hook_report::Source;
use crate::hook_settings;

/// The chosen per-launch hook delivery + the generated per-invocation `--settings`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HookDeliveryPlan {
    /// The delivery mode chosen for this launch.
    pub delivery: HookDelivery,
    /// The inline `--settings` JSON to inject — `Some` **iff** `delivery` is
    /// [`HookDelivery::PerInvocation`]; `None` for `GlobalBundle`/`Degraded`.
    pub injected_settings: Option<String>,
}

impl HookDeliveryPlan {
    /// A no-injection plan for the given delivery (the `GlobalBundle`/`Degraded` shape).
    #[must_use]
    fn without_injection(delivery: HookDelivery) -> Self {
        Self {
            delivery,
            injected_settings: None,
        }
    }
}

/// The **pure** decision: map the merge `confidence` + whether a verified global bundle
/// is installed to a [`HookDeliveryPlan`], generating the injected `--settings` JSON
/// (pointing at `crawmux_abs`, tagged [`Source::Injected`]) when — and only when — the
/// choice is [`HookDelivery::PerInvocation`].
///
/// Errors only when the choice is `PerInvocation` **and** `crawmux_abs` is not UTF-8
/// (the generator's sole failure). Callers that must not fail should fall back to a
/// no-injection plan (see [`decide`]).
pub fn plan_from(
    confidence: MergeConfidence,
    global_bundle_verified: bool,
    crawmux_abs: &Path,
) -> io::Result<HookDeliveryPlan> {
    let delivery = hook_probe::choose_delivery(confidence, global_bundle_verified);
    match delivery {
        HookDelivery::PerInvocation => {
            let injected = hook_settings::hooks_settings_string(crawmux_abs, Source::Injected)?;
            Ok(HookDeliveryPlan {
                delivery,
                injected_settings: Some(injected),
            })
        }
        HookDelivery::GlobalBundle | HookDelivery::Degraded => {
            Ok(HookDeliveryPlan::without_injection(delivery))
        }
    }
}

/// Decide the per-launch hook delivery end-to-end: run the **cached** merge probe
/// (§8.3/L104 — a cold cache spawns `claude`, so this is **blocking**; the caller runs
/// it off the async launch path), consult the installed global bundle, and generate.
///
/// Never panics. If the generator fails (a non-UTF-8 `crawmux_abs`, so per-invocation
/// injection is impossible), falls back to the global bundle when one is verified, else
/// [`HookDelivery::Degraded`].
#[must_use]
pub fn decide(
    crawmux_abs: &Path,
    probe: &ProbeParams,
    settings_paths: &[PathBuf],
    cache_file: Option<&Path>,
    bundle_paths: Option<&BundlePaths>,
) -> HookDeliveryPlan {
    let confidence = hook_probe::cached_or_probe(probe, settings_paths, cache_file);
    let global_bundle_verified = bundle_paths.is_some_and(hook_install::bundle_verified);
    match plan_from(confidence, global_bundle_verified, crawmux_abs) {
        Ok(plan) => plan,
        Err(e) => {
            // Only a non-UTF-8 crawmux path reaches here; per-invocation is impossible.
            tracing::warn!(error = %e, "could not generate injected hook settings; falling back");
            let delivery = if global_bundle_verified {
                HookDelivery::GlobalBundle
            } else {
                HookDelivery::Degraded
            };
            HookDeliveryPlan::without_injection(delivery)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::ffi::OsStrExt;
    use std::path::PathBuf;
    use std::time::Duration;

    fn crawmux() -> PathBuf {
        PathBuf::from("/opt/crawmux/crawmux")
    }

    // --- plan_from (pure) ---------------------------------------------------

    #[test]
    fn verified_is_per_invocation_with_generated_settings() {
        for bundle in [false, true] {
            let plan = plan_from(MergeConfidence::Verified, bundle, &crawmux()).unwrap();
            assert_eq!(plan.delivery, HookDelivery::PerInvocation);
            let injected = plan.injected_settings.expect("injected settings present");
            // The generated JSON is the real hooks shape (source=injected).
            let v: serde_json::Value = serde_json::from_str(&injected).unwrap();
            assert_eq!(v["hooks"]["Stop"][0]["hooks"][0]["args"][2], "injected");
            assert_eq!(
                v["hooks"]["Stop"][0]["hooks"][0]["command"],
                "/opt/crawmux/crawmux"
            );
        }
    }

    #[test]
    fn unmerged_or_inconclusive_uses_bundle_when_verified_else_degrades() {
        for confidence in [MergeConfidence::NotMerged, MergeConfidence::Inconclusive] {
            let with_bundle = plan_from(confidence, true, &crawmux()).unwrap();
            assert_eq!(with_bundle.delivery, HookDelivery::GlobalBundle);
            assert!(with_bundle.injected_settings.is_none());

            let no_bundle = plan_from(confidence, false, &crawmux()).unwrap();
            assert_eq!(no_bundle.delivery, HookDelivery::Degraded);
            assert!(no_bundle.injected_settings.is_none());
        }
    }

    #[test]
    fn per_invocation_with_a_non_utf8_path_is_an_error() {
        let bad = Path::new(std::ffi::OsStr::from_bytes(b"/x/\xff/crawmux"));
        assert!(plan_from(MergeConfidence::Verified, false, bad).is_err());
        // A non-per-invocation choice never generates, so it never fails on a bad path.
        assert!(plan_from(MergeConfidence::NotMerged, false, bad).is_ok());
    }

    // --- decide (composition) -----------------------------------------------

    fn probe_params<'a>(claude_bin: &'a Path, work_base: &'a Path) -> ProbeParams<'a> {
        ProbeParams {
            claude_bin,
            work_base,
            timeout: Duration::from_secs(2),
        }
    }

    #[test]
    fn decide_degrades_when_the_probe_is_inconclusive_and_no_bundle() {
        // A missing `claude` → the probe is Inconclusive; with no bundle → Degraded.
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("no-such-claude");
        let plan = decide(
            &crawmux(),
            &probe_params(&missing, dir.path()),
            &[],
            None,
            None,
        );
        assert_eq!(plan.delivery, HookDelivery::Degraded);
        assert!(plan.injected_settings.is_none());
    }

    #[test]
    fn decide_uses_a_verified_bundle_when_the_probe_is_inconclusive() {
        use std::os::unix::fs::PermissionsExt;
        // Install a real, Healthy global bundle; a missing `claude` → Inconclusive probe;
        // decide must fall to GlobalBundle (exercises the `bundle_verified` wiring).
        let dir = tempfile::tempdir().unwrap();
        let cfg = dir.path().join("cfg");
        std::fs::create_dir(&cfg).unwrap();
        std::fs::set_permissions(&cfg, std::fs::Permissions::from_mode(0o700)).unwrap();
        let bin = dir.path().join("crawmux");
        std::fs::write(&bin, b"crawmux stub\n").unwrap();
        let bundle = BundlePaths::under(&cfg);
        hook_install::install(&bin, &bundle).unwrap();
        assert!(hook_install::bundle_verified(&bundle));

        let missing = dir.path().join("no-such-claude");
        let plan = decide(
            &bin,
            &probe_params(&missing, dir.path()),
            &[],
            None,
            Some(&bundle),
        );
        assert_eq!(plan.delivery, HookDelivery::GlobalBundle);
        assert!(plan.injected_settings.is_none());
    }
}
