//! `crawmux attach|kill|ls|ui` (M7 line 117): the §11.3 `<name|id>` resolution +
//! the read/act subcommands that ride the Coordinator's one-shot `Query`.
//!
//! Resolution (§11.3): a selector is matched **first** as an exact `instance_id`
//! or a **unique id-prefix**, **then** as an exact (case-sensitive) `name`; a name
//! matching multiple instances is an error listing the candidates as
//! `host_id + instance_id + name`. An optional `host_id:name|id` selector is
//! reserved (parsed trivially — the left side filters by host in single-host v1).
//! If the Coordinator is unreachable the commands fail with an actionable error.
//!
//! The full clap surface + the complete `--grace`/`--name`/… flag set is line 118;
//! this slice wires the FLOW with minimal hand-parsing (mirroring `run`).

#![cfg(unix)]

use std::ffi::OsString;

use crawmux_core::config::Config;
use crawmux_core::sanitize::sanitize_to_printable;
use crawmux_core::status::Status;
use crawmux_core::wire::viewer_coord::{CoordToViewer, InstanceInfo, ViewerToCoord};
use crawmux_core::wire::ReqId;
use crawmux_proto::CodecId;
use crawmux_viewer::app::{run_attach, run_ui};
use crawmux_viewer::dashboard::{CoordClient, CoordError};

/// The viewer↔coord body codec (matches the dashboard client).
const CODEC: CodecId = CodecId::Postcard;

/// Display cap for operator free-text (`name`) in `ls`/error listings (§13).
const NAME_CAP: usize = 64;

/// Load config or print an actionable error and return the process exit code.
fn load_config() -> Result<Config, i32> {
    Config::load(None).map_err(|e| {
        eprintln!("crawmux: config: {e}");
        1
    })
}

/// A current-thread runtime for the one-shot async work (no daemon here).
fn runtime() -> Result<tokio::runtime::Runtime, i32> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| {
            eprintln!("crawmux: runtime: {e}");
            1
        })
}

/// Why a `<name|id>` selector did not resolve to exactly one instance.
enum ResolveError {
    /// No instance matched (as an id/prefix or an exact name).
    NotFound,
    /// The selector matched multiple instances (an ambiguous id-prefix or name).
    Ambiguous(Vec<(String, String, String)>), // (host_id, instance_id, name)
}

/// §11.3 resolution over a `Query` snapshot. Returns the single matching row.
fn resolve<'a>(
    instances: &'a [InstanceInfo],
    selector: &str,
) -> Result<&'a InstanceInfo, ResolveError> {
    // Optional reserved `host_id:name|id` — the left side filters by host (id or
    // label) in single-host v1; everything after the first ':' is the selector.
    // AIDEV-NOTE(§11.3): this `split_once(':')` means a NAME containing ':' would
    // mis-split (the part before ':' treated as a host filter). Not a concern for
    // the `<program>-<id>` default (basenames carry no colon), and `--name` is a
    // later flag (line 118); the id path always remains a colon-free fallback. If
    // `--name` ever allows ':', only split when the left side matches a known host.
    let (host_filter, sel) = match selector.split_once(':') {
        Some((h, s)) => (Some(h), s),
        None => (None, selector),
    };
    let filtered: Vec<&InstanceInfo> = instances
        .iter()
        .filter(|i| match host_filter {
            None => true,
            Some(h) => {
                let hid = i.host_id.to_string();
                hid.eq_ignore_ascii_case(h)
                    || hid
                        .to_ascii_uppercase()
                        .starts_with(&h.to_ascii_uppercase())
                    || i.host_label == h
            }
        })
        .collect();

    // 1. exact id / unique id-prefix. Ids are canonical uppercase Crockford; a
    //    selector that isn't a real id-prefix (e.g. a name with i/l/o/u, which
    //    ids never contain) simply matches zero ids and falls through to names —
    //    so no alphabet table is needed, we match against the live ids directly.
    let up = sel.to_ascii_uppercase();
    let id_hits: Vec<&InstanceInfo> = if sel.is_empty() {
        Vec::new()
    } else {
        filtered
            .iter()
            .copied()
            .filter(|i| i.instance_id.as_str().starts_with(&up))
            .collect()
    };
    if id_hits.len() == 1 {
        return Ok(id_hits[0]);
    }

    // 2. exact name (case-sensitive).
    let name_hits: Vec<&InstanceInfo> =
        filtered.iter().copied().filter(|i| i.name == sel).collect();
    if name_hits.len() == 1 {
        return Ok(name_hits[0]);
    }
    if name_hits.len() > 1 {
        return Err(ambiguous(&name_hits));
    }

    // 3. no name matched: surface an ambiguous id-prefix if there was one.
    if id_hits.len() > 1 {
        return Err(ambiguous(&id_hits));
    }
    Err(ResolveError::NotFound)
}

fn ambiguous(hits: &[&InstanceInfo]) -> ResolveError {
    ResolveError::Ambiguous(
        hits.iter()
            .map(|i| {
                (
                    i.host_id.to_string(),
                    i.instance_id.to_string(),
                    sanitize_to_printable(&i.name, NAME_CAP),
                )
            })
            .collect(),
    )
}

/// Print a resolution failure to stderr (the §11.3 candidate listing on ambiguity).
fn report_resolve_error(selector: &str, e: &ResolveError) {
    match e {
        ResolveError::NotFound => {
            eprintln!("crawmux: no instance matches {selector:?} (try `crawmux ls`)");
        }
        ResolveError::Ambiguous(cands) => {
            eprintln!(
                "crawmux: {selector:?} is ambiguous — {} matches:",
                cands.len()
            );
            for (host_id, instance_id, name) in cands {
                eprintln!("  {host_id}  {instance_id}  {name}");
            }
            eprintln!("disambiguate with the full instance id.");
        }
    }
}

/// Connect to the Coordinator, mapping an unreachable one to an actionable error
/// (§11.3). Each CLI action opens its own short-lived connection.
async fn connect(config: &Config) -> Result<CoordClient, String> {
    let sock = config.resolve_runtime_dir().join("coord.sock");
    CoordClient::connect(&sock, CODEC, config.hello_deadline())
        .await
        .map_err(|e| match e {
            CoordError::Transport(_) => format!(
                "cannot reach the Coordinator at {} ({e}); is one running? (`crawmux run` \
                 auto-starts it, or run `crawmux serve`)",
                sock.display()
            ),
            other => format!("coordinator handshake failed: {other}"),
        })
}

/// Issue a one-shot `Query` and return the dashboard snapshot. NB: the
/// Coordinator **closes the connection right after** the `Dashboard` (§11.3
/// "one-shot Dashboard then close"), so a follow-up action (`Kill`/`GetHistory`)
/// must open a FRESH connection — resolution and the action never share one.
async fn query_dashboard(config: &Config) -> Result<Vec<InstanceInfo>, String> {
    let mut client = connect(config).await?;
    client
        .send(&ViewerToCoord::Query)
        .await
        .map_err(|e| format!("query send failed: {e}"))?;
    loop {
        match client.recv().await {
            Ok(Some(CoordToViewer::Dashboard { instances })) => return Ok(instances),
            Ok(Some(_)) => continue, // tolerate an interleaved delta before the snapshot
            Ok(None) => return Err("the Coordinator closed the connection before answering".into()),
            Err(e) => return Err(format!("query read failed: {e}")),
        }
    }
}

/// `crawmux attach <name|id> [--steal]`.
pub fn cmd_attach(rest: &[OsString]) -> i32 {
    let mut selector: Option<String> = None;
    let mut steal = false;
    for a in rest {
        if a == "--steal" {
            steal = true;
        } else if a.to_string_lossy().starts_with('-') {
            eprintln!("crawmux attach: unknown flag {a:?} (supported: --steal)");
            return 2;
        } else if selector.is_none() {
            selector = Some(a.to_string_lossy().into_owned());
        } else {
            eprintln!("crawmux attach: unexpected extra argument {a:?}");
            return 2;
        }
    }
    let Some(selector) = selector else {
        eprintln!("crawmux attach: missing <name|id> (usage: crawmux attach <name|id> [--steal])");
        return 2;
    };

    let config = match load_config() {
        Ok(c) => c,
        Err(code) => return code,
    };
    let rt = match runtime() {
        Ok(r) => r,
        Err(code) => return code,
    };
    rt.block_on(async move {
        let instances = match query_dashboard(&config).await {
            Ok(i) => i,
            Err(e) => {
                eprintln!("crawmux attach: {e}");
                return 1;
            }
        };
        let endpoint = match resolve(&instances, &selector) {
            Ok(info) => info.attach_endpoint.clone(),
            Err(e) => {
                report_resolve_error(&selector, &e);
                return 1;
            }
        };
        // run_attach owns the terminal guard; detach / host-gone both exit.
        match run_attach(&config, &endpoint, steal).await {
            Ok(()) => 0,
            Err(e) => {
                eprintln!("crawmux attach: {e}");
                1
            }
        }
    })
}

/// `crawmux kill <name|id> [--force]`. (`--grace <s>` is deferred — see below.)
pub fn cmd_kill(rest: &[OsString]) -> i32 {
    let mut selector: Option<String> = None;
    let mut force = false;
    let mut iter = rest.iter();
    while let Some(a) = iter.next() {
        if a == "--force" {
            force = true;
        } else if a == "--grace" {
            // The viewer→coord `Kill` wire message carries no per-kill grace (the
            // Coordinator applies its §14 configured grace; re-issuing escalates to
            // force). A `--grace <s>` override needs a wire field — deferred.
            // AIDEV-TODO(M7 line 118): add `grace_ms` to `ViewerToCoord::Kill`
            // (append-compatible only via a new variant) + plumb it here.
            let _ = iter.next(); // consume the value if present
            eprintln!(
                "crawmux kill: --grace is not supported yet; the Coordinator uses its configured \
                 grace (re-run `kill --force` to escalate to an immediate SIGKILL)"
            );
            return 2;
        } else if a.to_string_lossy().starts_with('-') {
            eprintln!("crawmux kill: unknown flag {a:?} (supported: --force)");
            return 2;
        } else if selector.is_none() {
            selector = Some(a.to_string_lossy().into_owned());
        } else {
            eprintln!("crawmux kill: unexpected extra argument {a:?}");
            return 2;
        }
    }
    let Some(selector) = selector else {
        eprintln!("crawmux kill: missing <name|id> (usage: crawmux kill <name|id> [--force])");
        return 2;
    };

    let config = match load_config() {
        Ok(c) => c,
        Err(code) => return code,
    };
    let rt = match runtime() {
        Ok(r) => r,
        Err(code) => return code,
    };
    rt.block_on(async move {
        // Resolve on a Query connection (which the Coordinator then closes)...
        let instances = match query_dashboard(&config).await {
            Ok(i) => i,
            Err(e) => {
                eprintln!("crawmux kill: {e}");
                return 1;
            }
        };
        let info = match resolve(&instances, &selector) {
            Ok(info) => info,
            Err(e) => {
                report_resolve_error(&selector, &e);
                return 1;
            }
        };
        let name = sanitize_to_printable(&info.name, NAME_CAP);
        // Killing an already-EXITED (lingering) instance is a Coordinator no-op
        // (§11.4) — say so plainly rather than the misleading "terminating".
        if info.status == Status::Exited {
            let code = info
                .exit_code
                .map(|c| format!(" (code {c})"))
                .unwrap_or_default();
            println!("kill: {name} already exited{code}; nothing to terminate (dismiss it from the dashboard)");
            return 0;
        }
        let (host_id, instance_id) = (info.host_id, info.instance_id.clone());
        // ...then act on a FRESH connection (Query closed the previous one).
        let mut client = match connect(&config).await {
            Ok(c) => c,
            Err(e) => {
                eprintln!("crawmux kill: {e}");
                return 1;
            }
        };
        let req_id = ReqId(1);
        if let Err(e) = client
            .send(&ViewerToCoord::Kill {
                req_id,
                host_id,
                instance_id,
                force,
            })
            .await
        {
            eprintln!("crawmux kill: send failed: {e}");
            return 1;
        }
        // Await the correlated Ack.
        loop {
            match client.recv().await {
                Ok(Some(CoordToViewer::Ack {
                    req_id: r,
                    ok,
                    message,
                })) if r == req_id => {
                    if ok {
                        println!("kill: {name} — terminating");
                        return 0;
                    }
                    eprintln!(
                        "crawmux kill: the Coordinator rejected the request: {}",
                        message
                            .map(|m| sanitize_to_printable(&m, NAME_CAP))
                            .unwrap_or_else(|| "no reason given".into())
                    );
                    return 1;
                }
                Ok(Some(_)) => continue,
                Ok(None) => {
                    eprintln!("crawmux kill: the Coordinator closed the connection before acking");
                    return 1;
                }
                Err(e) => {
                    eprintln!("crawmux kill: read failed: {e}");
                    return 1;
                }
            }
        }
    })
}

/// `crawmux ls [--json] [--history <id>]`.
pub fn cmd_ls(rest: &[OsString]) -> i32 {
    let mut json = false;
    let mut history: Option<String> = None;
    let mut iter = rest.iter();
    while let Some(a) = iter.next() {
        if a == "--json" {
            json = true;
        } else if a == "--history" {
            match iter.next() {
                Some(id) => history = Some(id.to_string_lossy().into_owned()),
                None => {
                    eprintln!("crawmux ls: --history requires an <id>");
                    return 2;
                }
            }
        } else {
            eprintln!("crawmux ls: unknown argument {a:?} (supported: --json, --history <id>)");
            return 2;
        }
    }

    let config = match load_config() {
        Ok(c) => c,
        Err(code) => return code,
    };
    let rt = match runtime() {
        Ok(r) => r,
        Err(code) => return code,
    };
    rt.block_on(async move {
        match history {
            Some(selector) => ls_history(&config, &selector, json).await,
            None => ls_dashboard(&config, json).await,
        }
    })
}

async fn ls_dashboard(config: &Config, json: bool) -> i32 {
    let instances = match query_dashboard(config).await {
        Ok(i) => i,
        Err(e) => {
            eprintln!("crawmux ls: {e}");
            return 1;
        }
    };
    if json {
        match serde_json::to_string_pretty(&instances) {
            Ok(s) => println!("{s}"),
            Err(e) => {
                eprintln!("crawmux ls: json: {e}");
                return 1;
            }
        }
        return 0;
    }
    if instances.is_empty() {
        println!("(no instances)");
        return 0;
    }
    // A compact human table; operator free-text (name) is §13-sanitized.
    println!("{:<10}  {:<12}  {:<24}  PROGRAM", "ID", "STATUS", "NAME");
    for i in &instances {
        let exit = i.exit_code.map(|c| format!(" ({c})")).unwrap_or_default();
        println!(
            "{:<10}  {:<12}  {:<24}  {}",
            i.instance_id.as_str(),
            format!("{}{}", i.status, exit),
            sanitize_to_printable(&i.name, 24),
            sanitize_to_printable(&i.program, 32),
        );
    }
    0
}

async fn ls_history(config: &Config, selector: &str, json: bool) -> i32 {
    // Resolve on a Query connection (closed by the Coordinator after)...
    let instances = match query_dashboard(config).await {
        Ok(i) => i,
        Err(e) => {
            eprintln!("crawmux ls: {e}");
            return 1;
        }
    };
    let (host_id, instance_id) = match resolve(&instances, selector) {
        Ok(info) => (info.host_id, info.instance_id.clone()),
        Err(e) => {
            report_resolve_error(selector, &e);
            return 1;
        }
    };
    // ...then fetch history on a FRESH connection.
    let mut client = match connect(config).await {
        Ok(c) => c,
        Err(e) => {
            eprintln!("crawmux ls: {e}");
            return 1;
        }
    };
    if let Err(e) = client
        .send(&ViewerToCoord::GetHistory {
            host_id,
            instance_id: instance_id.clone(),
            limit: None,
        })
        .await
    {
        eprintln!("crawmux ls: history send failed: {e}");
        return 1;
    }
    let events = loop {
        match client.recv().await {
            Ok(Some(CoordToViewer::History { events, .. })) => break events,
            Ok(Some(_)) => continue,
            Ok(None) => {
                eprintln!("crawmux ls: the Coordinator closed the connection before answering");
                return 1;
            }
            Err(e) => {
                eprintln!("crawmux ls: history read failed: {e}");
                return 1;
            }
        }
    };
    if json {
        match serde_json::to_string_pretty(&events) {
            Ok(s) => println!("{s}"),
            Err(e) => {
                eprintln!("crawmux ls: json: {e}");
                return 1;
            }
        }
        return 0;
    }
    if events.is_empty() {
        println!("(no history for {instance_id})");
        return 0;
    }
    println!("{:<16}  STATUS", "TS(ms)");
    for e in &events {
        println!("{:<16}  {}", e.ts, e.status);
    }
    0
}

/// `crawmux ui` — the no-argument dashboard (attach on Enter, back on detach).
pub fn cmd_ui(rest: &[OsString]) -> i32 {
    if let Some(a) = rest.first() {
        eprintln!("crawmux ui: takes no arguments (got {a:?})");
        return 2;
    }
    let config = match load_config() {
        Ok(c) => c,
        Err(code) => return code,
    };
    let rt = match runtime() {
        Ok(r) => r,
        Err(code) => return code,
    };
    match rt.block_on(run_ui(&config)) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("crawmux ui: {e}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crawmux_core::ids::InstanceId;
    use crawmux_core::status::Liveness;
    use crawmux_core::status::Status;
    use crawmux_core::wire::{AttachEndpoint, HostId};

    fn row(id: &str, name: &str) -> InstanceInfo {
        InstanceInfo {
            host_id: HostId::generate(),
            host_label: "laptop".into(),
            instance_id: InstanceId::parse(id).expect("valid id"),
            name: name.into(),
            description: String::new(),
            note: None,
            manual_label: None,
            program: "sleep".into(),
            cwd: "/tmp".into(),
            status: Status::Working,
            liveness: Liveness::Live,
            status_summary: None,
            attention_reason: None,
            exit_code: None,
            last_activity_at: 0,
            started_at: 0,
            attach_endpoint: AttachEndpoint::LocalSocket(format!("/run/{id}.sock")),
        }
    }

    // Two valid 8-char Crockford ids (no I/L/O/U) sharing the prefix "ABC".
    const ID1: &str = "ABC12345";
    const ID2: &str = "ABC67890";
    const ID3: &str = "XYZ99999";

    fn ok(r: Result<&InstanceInfo, ResolveError>) -> &InstanceInfo {
        match r {
            Ok(i) => i,
            Err(_) => panic!("expected a unique match"),
        }
    }

    #[test]
    fn exact_full_id_resolves() {
        let rows = [row(ID1, "alpha"), row(ID2, "beta")];
        assert_eq!(ok(resolve(&rows, ID1)).name, "alpha");
        // Case-insensitive on the id (Crockford is case-folding).
        assert_eq!(ok(resolve(&rows, "abc12345")).name, "alpha");
    }

    #[test]
    fn unique_id_prefix_resolves() {
        let rows = [row(ID1, "alpha"), row(ID3, "gamma")];
        assert_eq!(ok(resolve(&rows, "XYZ")).name, "gamma");
        assert_eq!(ok(resolve(&rows, "x")).name, "gamma");
    }

    #[test]
    fn ambiguous_id_prefix_errors_with_candidates() {
        let rows = [row(ID1, "alpha"), row(ID2, "beta"), row(ID3, "gamma")];
        match resolve(&rows, "ABC") {
            Err(ResolveError::Ambiguous(c)) => assert_eq!(c.len(), 2),
            _ => panic!("expected ambiguous"),
        }
    }

    #[test]
    fn exact_name_resolves_and_is_case_sensitive() {
        let rows = [row(ID1, "build"), row(ID3, "other")];
        assert_eq!(ok(resolve(&rows, "build")).instance_id.as_str(), ID1);
        // A name with i/l/u never prefix-matches an id → falls to the name path;
        // wrong case does NOT match (names are case-sensitive).
        assert!(matches!(
            resolve(&rows, "Build"),
            Err(ResolveError::NotFound)
        ));
    }

    #[test]
    fn ambiguous_name_errors() {
        let rows = [row(ID1, "dup"), row(ID3, "dup")];
        match resolve(&rows, "dup") {
            Err(ResolveError::Ambiguous(c)) => assert_eq!(c.len(), 2),
            _ => panic!("expected ambiguous"),
        }
    }

    #[test]
    fn no_match_is_not_found() {
        let rows = [row(ID1, "alpha")];
        assert!(matches!(
            resolve(&rows, "nope"),
            Err(ResolveError::NotFound)
        ));
        assert!(matches!(resolve(&rows, ""), Err(ResolveError::NotFound)));
    }

    #[test]
    fn a_unique_id_prefix_beats_an_exact_name_on_another_row() {
        // Row A's id STARTS WITH "ABC"; row B is literally NAMED "ABC". §11.3 orders
        // the id/prefix match BEFORE the exact name, so "ABC" must resolve to A (the
        // id row), not B. Pins the precedence a silent id⇄name reorder would break.
        let rows = [row(ID1, "alpha"), row(ID3, "ABC")]; // ID1="ABC12345", ID3="XYZ99999"
        assert_eq!(
            ok(resolve(&rows, "ABC")).instance_id.as_str(),
            ID1,
            "the unique id-prefix match wins over an exact name match on another row"
        );
    }

    #[test]
    fn id_prefix_takes_precedence_but_falls_to_name_when_no_id_hits() {
        // "XYZ99999" is an exact id (→ id path); a name that is pure-Crockford but
        // matches no id prefix falls through to the name path.
        let rows = [row(ID1, "ABCDEF")];
        // "ABCDEF" prefix-matches ID1? ID1 = "ABC12345" — "ABCDEF" is NOT a prefix
        // (position 4 'D' vs '1'), so 0 id hits → resolve by the exact name.
        assert_eq!(ok(resolve(&rows, "ABCDEF")).instance_id.as_str(), ID1);
    }

    #[test]
    fn host_selector_prefix_filters() {
        let rows = [row(ID1, "alpha")];
        let hid = rows[0].host_id.to_string();
        // `host:sel` — the host part filters; the id still resolves.
        let sel = format!("{hid}:{ID1}");
        assert_eq!(ok(resolve(&rows, &sel)).name, "alpha");
        // A non-matching host filters everything out.
        assert!(matches!(
            resolve(&rows, "NOSUCHHOST:ABC12345"),
            Err(ResolveError::NotFound)
        ));
    }
}
