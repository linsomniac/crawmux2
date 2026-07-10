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
//! Each subcommand's option surface is a `clap` `Parser` (like `run`/`serve`/
//! `init`), so `attach`/`kill`/`ls`/`ui`/`diag` all carry a real `--help` and
//! share clap's usage-error exit code (2). The top-level `argv[1]` multiplexer
//! (main.rs) dispatches here; the `hook-report` fast path stays ahead of all
//! clap machinery (§18).
//!
//! The move to clap DELIBERATELY adopts clap-standard grammar in place of the
//! old hand-parser quirks, so these commands now behave exactly like the
//! already-clap `run`/`serve`/`init` and the wider ecosystem: a repeated flag is
//! rejected (was idempotent/last-wins); the `--flag=value` form is accepted
//! (was space-separated only); a bare `--` is the option terminator (was a usage
//! error on the no-positional commands); and a non-UTF-8 arg is a usage error
//! (was lossily mangled, then failed to resolve). Each of these is pinned by a
//! unit test in this module so a silent drift is caught.

#![cfg(unix)]

use std::ffi::OsString;

use clap::Parser;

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

/// Parse a subcommand's args via clap (synthetic `argv[0]` = the command name);
/// on error clap has already printed usage/help, so return its exit code (2 for
/// a usage error, 0 for `--help`/`--version`). Mirrors `admin::parse`.
fn parse<T: Parser>(name: &'static str, rest: &[OsString]) -> Result<T, i32> {
    let argv = std::iter::once(OsString::from(name)).chain(rest.iter().cloned());
    T::try_parse_from(argv).map_err(|e| {
        let _ = e.print();
        e.exit_code()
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

/// The outcome of matching a selector against a candidate set.
enum Match<'a> {
    One(&'a InstanceInfo),
    None,
    Ambiguous(Vec<&'a InstanceInfo>),
}

/// Match `sel` against `candidates` as (§11.3) an exact id / unique id-prefix
/// FIRST, then an exact case-sensitive name. Ids are canonical uppercase
/// Crockford, so a selector that isn't a real id-prefix (a name with i/l/o/u,
/// which ids never contain) matches zero ids and falls through to the name path —
/// no alphabet table needed; we match against the live ids directly.
fn match_selector<'a>(candidates: &[&'a InstanceInfo], sel: &str) -> Match<'a> {
    let up = sel.to_ascii_uppercase();
    let id_hits: Vec<&InstanceInfo> = if sel.is_empty() {
        Vec::new()
    } else {
        candidates
            .iter()
            .copied()
            .filter(|i| i.instance_id.as_str().starts_with(&up))
            .collect()
    };
    if id_hits.len() == 1 {
        return Match::One(id_hits[0]);
    }
    let name_hits: Vec<&InstanceInfo> = candidates
        .iter()
        .copied()
        .filter(|i| i.name == sel)
        .collect();
    if name_hits.len() == 1 {
        return Match::One(name_hits[0]);
    }
    if name_hits.len() > 1 {
        return Match::Ambiguous(name_hits);
    }
    // No name matched: an ambiguous id-prefix (if any) is the surviving reason.
    if id_hits.len() > 1 {
        return Match::Ambiguous(id_hits);
    }
    Match::None
}

/// Does `i`'s host match the reserved-selector host part `h` (id exact/prefix, or
/// the human label)?
fn host_matches(i: &InstanceInfo, h: &str) -> bool {
    let hid = i.host_id.to_string();
    hid.eq_ignore_ascii_case(h)
        || hid
            .to_ascii_uppercase()
            .starts_with(&h.to_ascii_uppercase())
        || i.host_label == h
}

/// §11.3 resolution over a `Query` snapshot. Returns the single matching row.
fn resolve<'a>(
    instances: &'a [InstanceInfo],
    selector: &str,
) -> Result<&'a InstanceInfo, ResolveError> {
    // PRIMARY: match the WHOLE selector as an id/prefix or exact name over all
    // instances. Trying the whole selector first means a name containing ':'
    // resolves correctly, and the reserved `host:` qualifier below can never
    // mis-target a differently-named row (it only runs as a fallback).
    let all: Vec<&InstanceInfo> = instances.iter().collect();
    match match_selector(&all, selector) {
        Match::One(i) => return Ok(i),
        Match::Ambiguous(hits) => return Err(ambiguous(&hits)),
        Match::None => {}
    }
    // FALLBACK: the reserved `host_id:name|id` selector (parsed trivially in
    // single-host v1) — ONLY when the whole selector didn't resolve AND the left
    // side names a known host, so it can never override a real id/name match.
    if let Some((h, sel)) = selector.split_once(':') {
        let host_hits: Vec<&InstanceInfo> =
            instances.iter().filter(|i| host_matches(i, h)).collect();
        if !host_hits.is_empty() {
            match match_selector(&host_hits, sel) {
                Match::One(i) => return Ok(i),
                Match::Ambiguous(hits) => return Err(ambiguous(&hits)),
                Match::None => {}
            }
        }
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
    // Bound the wait: a Coordinator that accepted the connection but never answers is
    // WEDGED — report an actionable error rather than hanging the CLI forever (§11.3).
    let read = async {
        loop {
            match client.recv().await {
                Ok(Some(CoordToViewer::Dashboard { instances })) => return Ok(instances),
                Ok(Some(_)) => continue, // tolerate an interleaved delta before the snapshot
                Ok(None) => {
                    return Err("the Coordinator closed the connection before answering".to_string())
                }
                Err(e) => return Err(format!("query read failed: {e}")),
            }
        }
    };
    match tokio::time::timeout(config.query_timeout(), read).await {
        Ok(result) => result,
        Err(_) => Err(format!(
            "the Coordinator at {} accepted the connection but did not answer within {:?}; \
             it may be wedged (take over with `crawmux serve --replace --force`)",
            config.resolve_runtime_dir().join("coord.sock").display(),
            config.query_timeout()
        )),
    }
}

/// `crawmux attach <name|id> [--steal]` (§11.2/§11.3). A `-`-leading name is
/// selectable with the standard `--` option terminator (`attach -- -weird-name`).
#[derive(Parser, Debug)]
#[command(
    name = "crawmux attach",
    about = "Attach a controller viewer to a session"
)]
struct AttachArgs {
    /// Steal control from the current controller (§11.2).
    #[arg(long)]
    steal: bool,
    /// The session to attach to (an id / unique id-prefix, or an exact name).
    #[arg(value_name = "name|id")]
    selector: String,
}

pub fn cmd_attach(rest: &[OsString]) -> i32 {
    let AttachArgs { selector, steal } = match parse::<AttachArgs>("crawmux attach", rest) {
        Ok(a) => a,
        Err(code) => return code,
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

/// `crawmux kill <name|id> [--grace <s>] [--force]` (§11.3). A `-`-leading name
/// is selectable with the standard `--` option terminator. `--grace <s>`
/// overrides the §14 grace for this kill (whole seconds).
#[derive(Parser, Debug)]
#[command(name = "crawmux kill", about = "Terminate a running session")]
struct KillArgs {
    /// Skip the graceful stop and SIGKILL the session's group immediately (§14).
    #[arg(long)]
    force: bool,
    /// A per-kill grace override in whole SECONDS (§11.3); default: the coord's
    /// configured grace.
    #[arg(long, value_name = "s")]
    grace: Option<u32>,
    /// The session to terminate (an id / unique id-prefix, or an exact name).
    #[arg(value_name = "name|id")]
    selector: String,
}

pub fn cmd_kill(rest: &[OsString]) -> i32 {
    let KillArgs {
        selector,
        force,
        grace: grace_secs,
    } = match parse::<KillArgs>("crawmux kill", rest) {
        Ok(a) => a,
        Err(code) => return code,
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
        // A `--grace <s>` override rides the append-safe KillGraced variant; a
        // plain kill uses Kill (the coord applies its §14 grace).
        let msg = match grace_secs {
            Some(secs) => ViewerToCoord::KillGraced {
                req_id,
                host_id,
                instance_id,
                grace_ms: secs.saturating_mul(1000),
                force,
            },
            None => ViewerToCoord::Kill {
                req_id,
                host_id,
                instance_id,
                force,
            },
        };
        if let Err(e) = client.send(&msg).await {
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

/// `crawmux ls [--json] [--history <id>]` (§11.3). With no `--history`, lists all
/// sessions; with it, one session's status-history.
#[derive(Parser, Debug)]
#[command(
    name = "crawmux ls",
    about = "List sessions / one session's status history"
)]
struct LsArgs {
    /// Emit the raw rows / history events as pretty JSON instead of a table.
    #[arg(long)]
    json: bool,
    /// Show the status history of one session (an id / unique id-prefix, or an
    /// exact name) instead of the session list.
    #[arg(long, value_name = "id")]
    history: Option<String>,
}

pub fn cmd_ls(rest: &[OsString]) -> i32 {
    let LsArgs { json, history } = match parse::<LsArgs>("crawmux ls", rest) {
        Ok(a) => a,
        Err(code) => return code,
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

/// `crawmux ui` — the no-argument dashboard. An empty clap `Parser` gives it a
/// real `--help` while rejecting any positional/flag as a usage error (exit 2).
#[derive(Parser, Debug)]
#[command(name = "crawmux ui", about = "Open the interactive dashboard")]
struct UiArgs {}

/// `crawmux ui` — the no-argument dashboard (attach on Enter, back on detach).
pub fn cmd_ui(rest: &[OsString]) -> i32 {
    let UiArgs {} = match parse::<UiArgs>("crawmux ui", rest) {
        Ok(a) => a,
        Err(code) => return code,
    };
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

/// `crawmux diag` — the no-argument diagnostics dump. An empty clap `Parser`
/// gives it a real `--help` while rejecting any positional/flag (exit 2).
#[derive(Parser, Debug)]
#[command(name = "crawmux diag", about = "Dump Coordinator diagnostics as JSON")]
struct DiagArgs {}

/// `crawmux diag` — dump the Coordinator's diagnostics as JSON (§16): the
/// registry rows, active id reservations, and the lock marker.
pub fn cmd_diag(rest: &[OsString]) -> i32 {
    let DiagArgs {} = match parse::<DiagArgs>("crawmux diag", rest) {
        Ok(a) => a,
        Err(code) => return code,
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
        let mut client = match connect(&config).await {
            Ok(c) => c,
            Err(e) => {
                eprintln!("crawmux diag: {e}");
                return 1;
            }
        };
        if let Err(e) = client.send(&ViewerToCoord::Diag).await {
            eprintln!("crawmux diag: send failed: {e}");
            return 1;
        }
        // Bound the wait: a wedged Coordinator (accepted, never answers) must not hang
        // `diag` either (§11.3, same guard as `query_dashboard`).
        let read = async {
            loop {
                match client.recv().await {
                    Ok(Some(CoordToViewer::Diag { json })) => {
                        println!("{json}");
                        return 0;
                    }
                    Ok(Some(_)) => continue, // tolerate an interleaved frame
                    Ok(None) => {
                        eprintln!(
                            "crawmux diag: the Coordinator closed the connection before answering"
                        );
                        return 1;
                    }
                    Err(e) => {
                        eprintln!("crawmux diag: read failed: {e}");
                        return 1;
                    }
                }
            }
        };
        match tokio::time::timeout(config.query_timeout(), read).await {
            Ok(code) => code,
            Err(_) => {
                eprintln!(
                    "crawmux diag: the Coordinator did not answer within {:?}; it may be wedged \
                     (take over with `crawmux serve --replace --force`)",
                    config.query_timeout()
                );
                1
            }
        }
    })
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

    fn row_labeled(id: &str, name: &str, host_label: &str) -> InstanceInfo {
        let mut r = row(id, name);
        r.host_label = host_label.into();
        r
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
        // `host:sel` — the whole "hid:ID1" misses (has ':'), so the reserved host
        // fallback filters by host and the id resolves.
        let sel = format!("{hid}:{ID1}");
        assert_eq!(ok(resolve(&rows, &sel)).name, "alpha");
        // A non-matching host filters everything out.
        assert!(matches!(
            resolve(&rows, "NOSUCHHOST:ABC12345"),
            Err(ResolveError::NotFound)
        ));
    }

    #[test]
    fn a_colon_bearing_name_resolves_as_a_whole_selector() {
        // A name literally containing ':' resolves — the WHOLE selector is tried
        // before the reserved host: split (the review-fix for the mis-split).
        let rows = [row(ID1, "web:app"), row(ID3, "other")];
        assert_eq!(ok(resolve(&rows, "web:app")).instance_id.as_str(), ID1);
    }

    #[test]
    fn a_host_qualifier_never_mistargets_a_colon_name() {
        // B is named "app" ON host label "web" — exactly the row a naive
        // split(':')→(host=web, sel=app) would mis-target. Resolving "web:app"
        // must still return A (the exact colon-name), proving whole-selector-first.
        let rows = [row(ID1, "web:app"), row_labeled(ID3, "app", "web")];
        assert_eq!(ok(resolve(&rows, "web:app")).instance_id.as_str(), ID1);
    }

    #[test]
    fn the_host_qualifier_is_only_a_fallback() {
        // No row is named "web:app"; B named "app" on host "web" → the reserved
        // host-qualified fallback resolves it.
        let rows = [row(ID1, "alpha"), row_labeled(ID3, "app", "web")];
        assert_eq!(ok(resolve(&rows, "web:app")).instance_id.as_str(), ID3);
    }

    /// Parse a subcommand's clap args the way `parse` does (synthetic argv[0]),
    /// returning the typed args or the clap error (its `exit_code()` is 2 for a
    /// usage error, 0 for `--help`/`--version`).
    fn try_parse<T: Parser>(v: &[&str]) -> Result<T, clap::Error> {
        let argv =
            std::iter::once(OsString::from("crawmux sub")).chain(v.iter().map(OsString::from));
        T::try_parse_from(argv)
    }

    /// Like [`try_parse`] but for RAW BYTE args, so a non-UTF-8 selector can be
    /// exercised (clap requires valid Unicode for a `String` value → a usage
    /// error, no lossy mangling).
    fn try_parse_os<T: Parser>(v: &[&[u8]]) -> Result<T, clap::Error> {
        use std::os::unix::ffi::OsStrExt;
        let argv = std::iter::once(OsString::from("crawmux sub"))
            .chain(v.iter().map(|b| std::ffi::OsStr::from_bytes(b).to_owned()));
        T::try_parse_from(argv)
    }

    #[test]
    fn attach_args_double_dash_allows_a_dash_leading_name() {
        // The standard clap `--` terminator makes a `-`-leading name selectable.
        let a: AttachArgs = try_parse(&["--", "-weird-name"]).unwrap();
        assert_eq!(a.selector, "-weird-name");
        assert!(!a.steal);
        // After `--`, a token that LOOKS like a flag is the literal selector — so
        // `attach -- --steal` selects the name "--steal", it does NOT set the flag.
        let a: AttachArgs = try_parse(&["--", "--steal"]).unwrap();
        assert_eq!(a.selector, "--steal");
        assert!(!a.steal);
    }

    #[test]
    fn attach_args_steal_before_or_after_the_selector() {
        let a: AttachArgs = try_parse(&["--steal", "web"]).unwrap();
        assert!(a.steal && a.selector == "web");
        let a: AttachArgs = try_parse(&["web", "--steal"]).unwrap();
        assert!(a.steal && a.selector == "web");
    }

    #[test]
    fn attach_args_errors_are_usage_errors() {
        // Missing selector / unknown flag / extra positional are all clap usage
        // errors (exit 2), and `--help` exits 0.
        assert_eq!(try_parse::<AttachArgs>(&[]).unwrap_err().exit_code(), 2);
        assert_eq!(
            try_parse::<AttachArgs>(&["--bogus"])
                .unwrap_err()
                .exit_code(),
            2
        );
        assert_eq!(
            try_parse::<AttachArgs>(&["a", "b"])
                .unwrap_err()
                .exit_code(),
            2
        );
        assert_eq!(
            try_parse::<AttachArgs>(&["--help"])
                .unwrap_err()
                .exit_code(),
            0
        );
    }

    #[test]
    fn attach_args_clap_standard_grammar_supersedes_the_old_quirks() {
        // These are DELIBERATE clap-standard behaviors that differ from the old
        // hand-parser; each is pinned so a regression is caught. (See the module
        // doc: attach/kill/ls/ui/diag now match run/serve/init and the ecosystem.)
        // (1) A repeated flag is a usage error (the old parser was idempotent).
        assert_eq!(
            try_parse::<AttachArgs>(&["--steal", "--steal", "web"])
                .unwrap_err()
                .exit_code(),
            2
        );
        // (5) A non-UTF-8 selector is a usage error (the old parser lossily
        // mangled it, then failed to resolve downstream).
        assert_eq!(
            try_parse_os::<AttachArgs>(&[b"\xff\xfe-name"])
                .unwrap_err()
                .exit_code(),
            2
        );
        // (6) No `-V`/`--version` on the subcommand (the version lives on the
        // top-level multiplexer only) — both are usage errors.
        assert_eq!(try_parse::<AttachArgs>(&["-V"]).unwrap_err().exit_code(), 2);
        assert_eq!(
            try_parse::<AttachArgs>(&["--version"])
                .unwrap_err()
                .exit_code(),
            2
        );
    }

    #[test]
    fn kill_args_force_grace_and_dash_name() {
        let k: KillArgs = try_parse(&["--force", "web"]).unwrap();
        assert!(k.force && k.selector == "web" && k.grace.is_none());
        // --grace <s> is parsed (seconds), in any position.
        let k: KillArgs = try_parse(&["--grace", "5", "web"]).unwrap();
        assert_eq!(k.grace, Some(5));
        assert_eq!(k.selector, "web");
        let k: KillArgs = try_parse(&["web", "--grace", "0", "--force"]).unwrap();
        assert!(k.force && k.grace == Some(0) && k.selector == "web");
        // --grace with a missing / non-numeric value is a usage error (exit 2).
        assert_eq!(
            try_parse::<KillArgs>(&["--grace"]).unwrap_err().exit_code(),
            2
        );
        assert_eq!(
            try_parse::<KillArgs>(&["--grace", "soon", "web"])
                .unwrap_err()
                .exit_code(),
            2
        );
        // `--` lets a dash-leading name through.
        let k: KillArgs = try_parse(&["--", "-dashname"]).unwrap();
        assert!(!k.force && k.selector == "-dashname");
        // Missing selector is a usage error.
        assert_eq!(try_parse::<KillArgs>(&[]).unwrap_err().exit_code(), 2);
    }

    #[test]
    fn kill_args_clap_standard_grammar_supersedes_the_old_quirks() {
        // DELIBERATE clap-standard behaviors, pinned (see the module doc).
        // (2) The `=`-form is accepted (the old space-separated hand-parser had
        // no `--grace=5` form).
        let k: KillArgs = try_parse(&["--grace=5", "web"]).unwrap();
        assert_eq!(k.grace, Some(5));
        assert_eq!(k.selector, "web");
        // (1) Repeated flags are usage errors (old: last-wins / idempotent).
        assert_eq!(
            try_parse::<KillArgs>(&["--force", "--force", "web"])
                .unwrap_err()
                .exit_code(),
            2
        );
        assert_eq!(
            try_parse::<KillArgs>(&["--grace", "1", "--grace", "2", "web"])
                .unwrap_err()
                .exit_code(),
            2
        );
        // (5) A non-UTF-8 selector is a usage error (old: lossy mangling).
        assert_eq!(
            try_parse_os::<KillArgs>(&[b"\xff\xfe-name"])
                .unwrap_err()
                .exit_code(),
            2
        );
    }

    #[test]
    fn ls_args_json_and_history() {
        let l: LsArgs = try_parse(&["--json"]).unwrap();
        assert!(l.json && l.history.is_none());
        let l: LsArgs = try_parse(&["--history", "ABC123"]).unwrap();
        assert_eq!(l.history.as_deref(), Some("ABC123"));
        // (2) The `=`-form is accepted.
        let l: LsArgs = try_parse(&["--history=ABC"]).unwrap();
        assert_eq!(l.history.as_deref(), Some("ABC"));
        // --history without a value, and an unexpected positional, are usage errors.
        assert_eq!(
            try_parse::<LsArgs>(&["--history"]).unwrap_err().exit_code(),
            2
        );
        assert_eq!(try_parse::<LsArgs>(&["stray"]).unwrap_err().exit_code(), 2);
    }

    #[test]
    fn ls_args_clap_standard_grammar_supersedes_the_old_quirks() {
        // DELIBERATE clap-standard behaviors, pinned (see the module doc).
        // (3) A bare `--` is accepted as the option terminator (old: exit 2); ls
        // takes no positional, so it parses to the default (no history, no json).
        let l: LsArgs = try_parse(&["--"]).unwrap();
        assert!(!l.json && l.history.is_none());
        // (1) A repeated `--json` is a usage error (old: idempotent).
        assert_eq!(
            try_parse::<LsArgs>(&["--json", "--json"])
                .unwrap_err()
                .exit_code(),
            2
        );
        // (4) `--history --json` is a MISSING-VALUE usage error: clap will not
        // swallow the following flag as the value (old: "--json" BECAME the
        // history selector, silently losing the --json intent).
        assert_eq!(
            try_parse::<LsArgs>(&["--history", "--json"])
                .unwrap_err()
                .exit_code(),
            2
        );
    }

    #[test]
    fn ui_and_diag_take_no_args() {
        // The empty parsers accept nothing but still expose `--help` (exit 0).
        assert!(try_parse::<UiArgs>(&[]).is_ok());
        assert!(try_parse::<DiagArgs>(&[]).is_ok());
        assert_eq!(try_parse::<UiArgs>(&["extra"]).unwrap_err().exit_code(), 2);
        assert_eq!(
            try_parse::<DiagArgs>(&["--nope"]).unwrap_err().exit_code(),
            2
        );
        assert_eq!(try_parse::<UiArgs>(&["--help"]).unwrap_err().exit_code(), 0);
        assert_eq!(
            try_parse::<DiagArgs>(&["--help"]).unwrap_err().exit_code(),
            0
        );
        // (3) A bare `--` is accepted as the option terminator (old: exit 2) — a
        // no-positional command then parses to its empty args.
        assert!(try_parse::<UiArgs>(&["--"]).is_ok());
        assert!(try_parse::<DiagArgs>(&["--"]).is_ok());
        // (6) No `-V`/`--version` on the subcommand (top-level only) — usage error.
        assert_eq!(try_parse::<UiArgs>(&["-V"]).unwrap_err().exit_code(), 2);
        assert_eq!(
            try_parse::<UiArgs>(&["--version"]).unwrap_err().exit_code(),
            2
        );
    }
}
