//! Process supervision for Redis and Sentinel subprocesses.
//!
//! Spawns both processes, forwards OS signals to them, and exits the container
//! if either dies — letting Railway's restart policy handle recovery. On a
//! graceful stop (SIGTERM/SIGINT), `demote_on_shutdown::demote_before_shutdown`
//! runs first — see that module for why and how — and only then does the
//! existing `graceful_shutdown` sequence run, unchanged.

use crate::bitnami_env::ServerArgs;
use crate::demote_on_shutdown::{self, DemoteTarget};
use crate::rdb_owner;
use crate::redis_conf::{aof_manifest_exists, quarantine_unloadable_aof_dir};
use anyhow::{Context, Result};
use common::{Telemetry, TelemetryEvent};
use nix::sys::signal::{self, Signal};
use nix::unistd::Pid;
use redis::Client;
use std::process::ExitStatus;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::process::{Child, Command};
use tokio::signal::unix::{signal, SignalKind};
use tracing::{error, info, warn};

/// How long a launch carrying customer arguments is watched for an early
/// exit. redis-server opens its listener within a second of starting, before
/// it loads any data; past this the launch is taken as running.
const STARTUP_WATCH: Duration = Duration::from_secs(30);
const STARTUP_POLL: Duration = Duration::from_millis(20);

/// How long `redis-check-aof` may read before the wrapper stops waiting for
/// its verdict. The container is already on its way out when it is asked.
const AOF_CHECK_LIMIT: Duration = Duration::from_secs(300);
/// How often [`watch_until_loaded`] asks redis-server whether it answers yet.
const LOAD_POLL: Duration = Duration::from_millis(100);

/// Start redis-server on the generated redis.conf.
///
/// With no customer arguments (`server_args` empty — every Sentinel node,
/// and every standalone node that sets neither `REDIS_EXTRA_FLAGS` nor
/// `REDIS_DISABLE_COMMANDS`) this is one spawn of `redis-server <conf>`,
/// nothing watched, as it has always been.
///
/// With them, the arguments go after the config file, where redis-server
/// lets them win over it. They are the customer's words, and redis-server
/// exits at once over a directive it does not know, a value it cannot parse
/// or a command it does not have — a typo in a variable would crash-loop the
/// database. So each launch is watched until Redis listens, and one that
/// exits first is replaced by the next of `ServerArgs::launch_attempts`,
/// down to the bare launch. The last attempt is returned unwatched:
/// whatever it does is `supervise`'s to handle, as before.
///
/// "Exited before it listened" is exactly the window redis-server rejects
/// its configuration in: it parses the config, binds, and only then loads
/// the dataset. A launch that dies later is not retried — and retrying one
/// that died in between by a hair would load the same dataset anyway, since
/// no flag that chooses it is ever passed (`bitnami_env::SUPERVISOR_OWNED`).
pub async fn spawn_redis(
    data_dir: &str,
    redis_port: u16,
    server_args: &ServerArgs,
    telemetry: &Telemetry,
) -> Result<Child> {
    let conf = format!("{}/redis.conf", data_dir);
    let mut attempts = server_args.launch_attempts().into_iter().peekable();

    while let Some(attempt) = attempts.next() {
        if attempt.args.is_empty() {
            info!(conf, "starting redis-server");
        } else {
            // Which variables, never their words: a flag's value can be a
            // secret (`--user app >password`).
            info!(conf, applying = attempt.applied, "starting redis-server");
        }
        let mut child = Command::new("redis-server")
            .arg(&conf)
            .args(&attempt.args)
            .kill_on_drop(false)
            .spawn()
            .context("failed to spawn redis-server")?;

        let Some(next) = attempts.peek() else {
            return Ok(child);
        };
        let Some(status) = exited_before_listening(&mut child, redis_port).await else {
            return Ok(child);
        };
        let fallback = if next.args.is_empty() {
            "neither variable".to_string()
        } else {
            format!("{} only", next.applied)
        };
        let error = format!(
            "Redis did not start with {} applied: redis-server stopped ({}) before it \
             listened, and its own log lines above name what it rejected. Starting it again \
             with {} so the database stays up. Fix the variable and redeploy to apply it.",
            attempt.applied, status, fallback
        );
        warn!("{error}");
        telemetry.send(TelemetryEvent::ComponentError {
            component: "redis-wrapper".to_string(),
            error,
            context: "startup".to_string(),
        });
    }
    unreachable!("launch_attempts always ends with the bare launch")
}

/// Waits for a just-spawned redis-server to either accept a TCP connection
/// on its port or exit. `Some(status)` if it exited first; `None` once it
/// listens, or when it does neither within `STARTUP_WATCH` (still running,
/// so not a rejected configuration).
///
/// A bare TCP connect, not a PING: the listener is up before the dataset
/// loads, the connect needs no password and no command the customer may have
/// disabled, and Redis logs nothing for a connection that sends nothing.
async fn exited_before_listening(child: &mut Child, redis_port: u16) -> Option<ExitStatus> {
    let deadline = tokio::time::Instant::now() + STARTUP_WATCH;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => return Some(status),
            Ok(None) => {}
            // Cannot tell: leave it to `supervise`, which waits on it too.
            Err(_) => return None,
        }
        let connect = tokio::net::TcpStream::connect(("127.0.0.1", redis_port));
        if matches!(
            tokio::time::timeout(Duration::from_millis(200), connect).await,
            Ok(Ok(_))
        ) {
            return None;
        }
        if tokio::time::Instant::now() >= deadline {
            warn!(
                "redis-server neither listened nor exited within {}s of starting; carrying on",
                STARTUP_WATCH.as_secs()
            );
            return None;
        }
        tokio::time::sleep(STARTUP_POLL).await;
    }
}

/// Parsed slice of `INFO persistence`: (aof enabled, rewrite in progress).
fn aof_status_from_info(info: &str) -> (bool, bool) {
    let flag = |needle: &str| info.lines().any(|line| line.trim_end() == needle);
    (flag("aof_enabled:1"), flag("aof_rewrite_in_progress:1"))
}

/// What the reconcile loop should do next, given the observable state.
#[derive(Debug, PartialEq, Eq)]
enum AofNudge {
    /// The manifest exists — the migration is durably committed.
    Done,
    /// AOF is off; `CONFIG SET appendonly yes` starts the enable + rewrite.
    EnableAof,
    /// A rewrite is running; poll again soon.
    Wait,
    /// AOF is nominally on, nothing is running, and there is no manifest:
    /// the previous rewrite child died. `CONFIG SET` is a no-op here —
    /// only `BGREWRITEAOF` starts a new attempt.
    StartRewrite,
}

fn aof_nudge(manifest_exists: bool, enabled: bool, in_progress: bool) -> AofNudge {
    if manifest_exists {
        AofNudge::Done
    } else if !enabled {
        AofNudge::EnableAof
    } else if in_progress {
        AofNudge::Wait
    } else {
        AofNudge::StartRewrite
    }
}

/// Drive the adopted dataset's AOF migration until it is durably committed.
///
/// `CONFIG SET appendonly yes` only STARTS the migration: Redis rewrites the
/// in-memory dataset into the AOF in a background child and commits by
/// atomically renaming the manifest into place. The child can fail — fork
/// under the memory pressure that follows loading a large RDB, a full volume
/// — and a failed child leaves AOF nominally enabled with nothing durable.
/// Re-issuing CONFIG SET is a no-op in that state; BGREWRITEAOF is what
/// starts a new attempt.
///
/// So this reconciles instead of firing once: wait out the RDB load, then
/// keep nudging Redis until the manifest exists. Runs for as long as it
/// takes — it lives in a background task that dies with the container, and a
/// boot that never commits a manifest re-triggers the migration on the next
/// one. While it retries, the node serves the adopted data with RDB save
/// points as its durability — exactly what the standalone service had before
/// conversion.
pub async fn enable_aof_after_rdb_load(
    port: u16,
    password: &str,
    data_dir: &str,
    telemetry: &Telemetry,
) {
    let url = crate::sentinel_query::build_redis_url("127.0.0.1", port, password);
    let client = match Client::open(crate::credentials::active_url(url)) {
        Ok(client) => client,
        Err(err) => {
            error!(error = %err, "failed to build redis client for the AOF migration");
            return;
        }
    };

    // Phase 1: wait out the RDB load. Redis listens before it finishes
    // loading and answers -LOADING to most commands, so the command has to be
    // retried, not just the connection. No deadline: a huge RDB takes as long
    // as it takes, and if redis dies instead, supervise exits the container.
    let mut waiting_logged = false;
    let dbsize: i64 = loop {
        let attempt = async {
            let mut conn = client.get_multiplexed_async_connection().await?;
            redis::cmd("DBSIZE").query_async::<i64>(&mut conn).await
        }
        .await;
        match attempt {
            Ok(n) => break n,
            Err(_) => {
                if !waiting_logged {
                    info!("waiting for redis to finish loading the adopted dataset");
                    waiting_logged = true;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    };

    // Phase 2: reconcile until the manifest exists. Healthy waits (rewrite
    // running) poll fast; failure paths back off, since each BGREWRITEAOF
    // attempt forks the whole dataset.
    let mut reported = false;
    let mut backoff = Duration::from_secs(1);
    loop {
        // Ok(true) = progressing (done, just enabled, or a rewrite is running).
        // Ok(false) = a previous rewrite child failed; a new attempt was started.
        let step: Result<bool, redis::RedisError> = async {
            let mut conn = client.get_multiplexed_async_connection().await?;
            let info: String = redis::cmd("INFO")
                .arg("persistence")
                .query_async(&mut conn)
                .await?;
            let (enabled, in_progress) = aof_status_from_info(&info);
            match aof_nudge(aof_manifest_exists(data_dir), enabled, in_progress) {
                AofNudge::Done | AofNudge::Wait => Ok(true),
                AofNudge::EnableAof => {
                    redis::cmd("CONFIG")
                        .arg("SET")
                        .arg("appendonly")
                        .arg("yes")
                        .query_async::<()>(&mut conn)
                        .await?;
                    Ok(true)
                }
                AofNudge::StartRewrite => {
                    redis::cmd("BGREWRITEAOF")
                        .query_async::<String>(&mut conn)
                        .await?;
                    Ok(false)
                }
            }
        }
        .await;

        if aof_manifest_exists(data_dir) {
            info!(
                keys_adopted = dbsize,
                "enabled AOF after loading adopted RDB"
            );
            return;
        }

        match step {
            Ok(true) => backoff = Duration::from_secs(1),
            Ok(false) => {
                warn!("background AOF rewrite did not commit; started a new attempt");
                if !reported {
                    reported = true;
                    telemetry.send(TelemetryEvent::ComponentError {
                        component: "redis-wrapper".to_string(),
                        error: "AOF migration rewrite failing; retrying".to_string(),
                        context: "startup".to_string(),
                    });
                }
                backoff = (backoff * 2).min(Duration::from_secs(300));
            }
            Err(err) => {
                warn!(error = %err, "AOF migration attempt failed; will retry");
                if !reported {
                    reported = true;
                    telemetry.send(TelemetryEvent::ComponentError {
                        component: "redis-wrapper".to_string(),
                        error: format!("AOF migration failing; retrying: {}", err),
                        context: "startup".to_string(),
                    });
                }
                backoff = (backoff * 2).min(Duration::from_secs(300));
            }
        }
        tokio::time::sleep(backoff).await;
    }
}

pub async fn spawn_sentinel(data_dir: &str) -> Result<Child> {
    let conf = format!("{}/sentinel.conf", data_dir);
    info!(conf, "starting redis-sentinel");

    Command::new("redis-server")
        .arg(&conf)
        .arg("--sentinel")
        .kill_on_drop(false)
        .spawn()
        .context("failed to spawn redis-sentinel")
}

/// Run the supervisor loop.
///
/// Waits for either child to exit, for a termination signal, or for a
/// self-heal restart request. On SIGTERM/SIGINT, a colocated master first
/// gets a chance to trigger its own failover (`demote_on_shutdown`) before
/// both children are forwarded the signal and we wait briefly before
/// exiting.
///
/// `restart_rx` is how an in-process watcher (the ghost-master watcher)
/// asks for a restart through the boot path: the children are shut down
/// gracefully and the process exits NON-zero, because the restart is a
/// recovery action — under an on-failure restart policy a clean exit would
/// strand the container stopped instead of rebooting it into the boot-time
/// sanitizer the restart exists to run. `demote_on_shutdown` is skipped on
/// this path on purpose: the trigger condition is "no node is master", so
/// there is nothing to demote and no live consensus to run an election.
///
/// Every path out of here runs after redis-server has exited, and records
/// the `dump.rdb` it left in `data_dir` as this image's own
/// (`rdb_owner`): the shutdown save on a clean stop, the last BGSAVE on a
/// crash. Either is a snapshot the AOF already holds in full, and the next
/// boot must not read it as an RDB that outlived the AOF.
pub async fn supervise(
    mut redis: Child,
    mut sentinel: Option<Child>,
    demote_target: DemoteTarget,
    mut restart_rx: tokio::sync::mpsc::Receiver<String>,
    data_dir: String,
    aof_off_load_watch: Option<Arc<AtomicBool>>,
) -> Result<()> {
    let mut sigterm = signal(SignalKind::terminate())?;
    let mut sigint = signal(SignalKind::interrupt())?;

    let redis_pid = redis.id().map(|id| Pid::from_raw(id as i32));
    let mut sentinel_pid = sentinel
        .as_ref()
        .and_then(|s| s.id())
        .map(|id| Pid::from_raw(id as i32));

    loop {
        tokio::select! {
            _ = crate::credentials::RESTART_SENTINEL.notified() => {
                if let Some(ref mut child) = sentinel {
                    if let Some(pid) = sentinel_pid { let _ = signal::kill(pid, Signal::SIGTERM); }
                    if tokio::time::timeout(Duration::from_secs(5), child.wait()).await.is_err() {
                        child.kill().await?;
                        child.wait().await?;
                    }
                    crate::credentials::rewrite_sentinel_password(&data_dir)?;
                    let child = spawn_sentinel(&data_dir).await?;
                    sentinel_pid = child.id().map(|id| Pid::from_raw(id as i32));
                    sentinel = Some(child);
                }
            }
            status = redis.wait() => {
                match &status {
                    Ok(s) => error!(code = s.code(), "redis-server exited unexpectedly"),
                    Err(e) => error!(error = %e, "redis-server wait error"),
                }
                if let (Some(loaded), Ok(exit)) = (&aof_off_load_watch, &status) {
                    let loaded = loaded.load(Ordering::SeqCst);
                    set_aside_unloadable_aof(&data_dir, exit.code(), loaded).await;
                }
                own_rdb_after_redis_exit(&data_dir);
                // Kill sentinel before exiting
                if let (Some(ref mut s), Some(pid)) = (&mut sentinel, sentinel_pid) {
                    let _ = signal::kill(pid, Signal::SIGTERM);
                    let _ = s.wait().await;
                }
                std::process::exit(1);
            }

            status = async {
                match sentinel.as_mut() {
                    Some(s) => s.wait().await,
                    None => std::future::pending().await,
                }
            } => {
                match status {
                    Ok(s) => error!(code = s.code(), "redis-sentinel exited unexpectedly"),
                    Err(e) => error!(error = %e, "redis-sentinel wait error"),
                }
                // Kill Redis before exiting
                if let Some(pid) = redis_pid {
                    let _ = signal::kill(pid, Signal::SIGTERM);
                    let _ = redis.wait().await;
                }
                own_rdb_after_redis_exit(&data_dir);
                std::process::exit(1);
            }

            Some(reason) = restart_rx.recv() => {
                warn!(%reason, "self-heal requested a restart through the boot path");
                graceful_shutdown(redis_pid, sentinel_pid, &mut redis, &mut sentinel, &data_dir).await;
                // Non-zero on purpose — see the function doc.
                std::process::exit(1);
            }

            _ = sigterm.recv() => {
                info!("received SIGTERM, shutting down");
                demote_on_shutdown::demote_before_shutdown(&demote_target, sentinel.is_some()).await;
                graceful_shutdown(redis_pid, sentinel_pid, &mut redis, &mut sentinel, &data_dir).await;
                std::process::exit(0);
            }

            _ = sigint.recv() => {
                info!("received SIGINT, shutting down");
                demote_on_shutdown::demote_before_shutdown(&demote_target, sentinel.is_some()).await;
                graceful_shutdown(redis_pid, sentinel_pid, &mut redis, &mut sentinel, &data_dir).await;
                std::process::exit(0);
            }
        }
    }
}

async fn graceful_shutdown(
    redis_pid: Option<Pid>,
    sentinel_pid: Option<Pid>,
    redis: &mut Child,
    sentinel: &mut Option<Child>,
    data_dir: &str,
) {
    // Sentinel first so it doesn't trigger spurious failovers. By the time
    // this runs, `demote_on_shutdown::demote_before_shutdown` (called by
    // `supervise` before this function) has already used the local Sentinel
    // to drive a failover if this node was master — signaling it here is
    // just the normal, unchanged teardown of a Sentinel that (on a master)
    // has already done its one job for this shutdown.
    if let (Some(ref mut s), Some(pid)) = (sentinel, sentinel_pid) {
        info!("sending SIGTERM to redis-sentinel");
        let _ = signal::kill(pid, Signal::SIGTERM);
        tokio::select! {
            _ = s.wait() => {}
            _ = tokio::time::sleep(tokio::time::Duration::from_secs(10)) => {
                warn!("redis-sentinel did not exit in time, killing");
                let _ = s.kill().await;
            }
        }
    }

    if let Some(pid) = redis_pid {
        info!("sending SIGTERM to redis-server");
        let _ = signal::kill(pid, Signal::SIGTERM);
        tokio::select! {
            _ = redis.wait() => {}
            _ = tokio::time::sleep(tokio::time::Duration::from_secs(30)) => {
                warn!("redis-server did not exit in time, killing");
                let _ = redis.kill().await;
            }
        }
    }
    own_rdb_after_redis_exit(data_dir);
}

/// Flips to `true` the first time redis-server answers a command in this
/// run: from then on its dataset is loaded, and an exit is not a load failure.
/// Redis listens before it loads and answers -LOADING until it is done, so a
/// connection alone proves nothing.
pub fn watch_until_loaded(port: u16, password: &str) -> Arc<AtomicBool> {
    let loaded = Arc::new(AtomicBool::new(false));
    let url = crate::sentinel_query::build_redis_url("127.0.0.1", port, password);
    let flag = loaded.clone();
    tokio::spawn(async move {
        let Ok(client) = Client::open(crate::credentials::active_url(url)) else {
            return;
        };
        loop {
            let answered = async {
                let mut conn = client.get_multiplexed_async_connection().await?;
                redis::cmd("DBSIZE").query_async::<i64>(&mut conn).await
            }
            .await;
            if answered.is_ok() {
                flag.store(true, Ordering::SeqCst);
                return;
            }
            tokio::time::sleep(LOAD_POLL).await;
        }
    });
    loaded
}

/// redis-server stopped on a node whose Bitnami image ran with AOF off
/// (`bitnami_env::ran_without_aof`, standalone only), before it ever answered
/// a command (`loaded`, from [`watch_until_loaded`]). If the
/// `appendonlydir` on the volume is why, set it aside so the restart that
/// follows this exit comes up on what Bitnami would have loaded — see
/// `redis_conf::quarantine_unloadable_aof_dir`.
///
/// "Is why" takes every part of [`aof_stopped_redis`]: redis-server exits 1
/// on a dataset it cannot load (a signal, an OOM kill or a clean stop is not
/// that), it did so before its load finished, and `redis-check-aof` on the
/// manifest then says the same of the files. None alone is enough — the
/// checker also rejects a truncated tail that redis-server loads, so an exit
/// at runtime must never be judged by it, and redis-server exits 1 for other
/// reasons.
async fn set_aside_unloadable_aof(data_dir: &str, exit_code: Option<i32>, loaded: bool) {
    let manifest_exists = aof_manifest_exists(data_dir);
    let check_passed = if exit_code == Some(1) && !loaded && manifest_exists {
        aof_check_passes(data_dir).await
    } else {
        None
    };
    if !aof_stopped_redis(exit_code, loaded, manifest_exists, check_passed) {
        return;
    }
    match quarantine_unloadable_aof_dir(data_dir) {
        Ok(Some(aside)) => warn!(
            to = %aside.display(),
            "REDIS_AOF_ENABLED=no and redis-server could not load the appendonlydir on this \
             volume — moved aside; the restart loads what the previous image would have"
        ),
        Ok(None) => {}
        Err(err) => error!(
            error = %err,
            "could not move the unloadable appendonlydir aside; the restart will fail the same way"
        ),
    }
}

/// Whether redis-server's exit is the AOF's doing. `check_passed` is
/// `redis-check-aof`'s verdict, `None` when it could not be asked.
fn aof_stopped_redis(
    exit_code: Option<i32>,
    loaded: bool,
    manifest_exists: bool,
    check_passed: Option<bool>,
) -> bool {
    exit_code == Some(1) && !loaded && manifest_exists && check_passed == Some(false)
}

/// `redis-check-aof` on the volume's manifest: `Some(true)` valid,
/// `Some(false)` not, `None` when the checker did not run to a verdict
/// (missing binary, killed, or still reading after `AOF_CHECK_LIMIT`).
/// Read-only: never `--fix`.
async fn aof_check_passes(data_dir: &str) -> Option<bool> {
    let manifest = format!("{}/appendonlydir/appendonly.aof.manifest", data_dir);
    let check = Command::new("redis-check-aof")
        .arg(&manifest)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .status();
    match tokio::time::timeout(AOF_CHECK_LIMIT, check).await {
        Ok(Ok(status)) => status.code().map(|code| code == 0),
        Ok(Err(err)) => {
            warn!(error = %err, "could not run redis-check-aof; leaving the appendonlydir as it is");
            None
        }
        Err(_) => {
            warn!("redis-check-aof did not finish in time; leaving the appendonlydir as it is");
            None
        }
    }
}

/// redis-server has exited under this supervisor: whatever `dump.rdb` is on
/// the volume now, it wrote (or it predates this run and was already
/// accounted for at boot). Record it so the next boot trusts the AOF beside
/// it instead of comparing timestamps — see `rdb_owner`.
fn own_rdb_after_redis_exit(data_dir: &str) {
    if let Err(err) = rdb_owner::record(data_dir) {
        warn!(
            error = %err,
            "could not record the RDB redis-server left behind — the next boot falls back \
             to comparing its timestamp against the AOF"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{aof_status_from_info, aof_stopped_redis};

    // The AOF is set aside only when redis-server exited 1 over a manifest
    // that is there and the checker rejected: each of the three, alone or in
    // pairs, leaves the volume as it is.
    #[test]
    fn aof_stopped_redis_takes_exit_one_before_the_load_a_manifest_and_a_failed_check() {
        assert!(aof_stopped_redis(Some(1), false, true, Some(false)));

        // The checker passed, could not be asked, or was never needed.
        assert!(!aof_stopped_redis(Some(1), false, true, Some(true)));
        assert!(!aof_stopped_redis(Some(1), false, true, None));
        // Redis had loaded this AOF and was serving: the exit came later, and
        // the checker rejects a torn tail the next boot loads.
        assert!(!aof_stopped_redis(Some(1), true, true, Some(false)));
        // No manifest: nothing redis-server could have refused to load.
        assert!(!aof_stopped_redis(Some(1), false, false, Some(false)));
        // A clean stop, another exit code, a signal (OOM kill).
        assert!(!aof_stopped_redis(Some(0), false, true, Some(false)));
        assert!(!aof_stopped_redis(Some(2), false, true, Some(false)));
        assert!(!aof_stopped_redis(None, false, true, Some(false)));
    }

    // Real `INFO persistence` lines are CRLF-terminated; keep that in the
    // samples so the parser is tested against what Redis actually sends.
    fn info(enabled: u8, in_progress: u8) -> String {
        format!(
            "# Persistence\r\naof_enabled:{}\r\naof_rewrite_in_progress:{}\r\naof_last_bgrewrite_status:ok\r\n",
            enabled, in_progress
        )
    }

    #[test]
    fn parses_enabled_with_rewrite_running() {
        assert_eq!(aof_status_from_info(&info(1, 1)), (true, true));
    }

    #[test]
    fn parses_enabled_and_idle() {
        // The failure-recovery branch: enabled, idle, and (per the caller) no
        // manifest — the state a dead rewrite child leaves behind.
        assert_eq!(aof_status_from_info(&info(1, 0)), (true, false));
    }

    #[test]
    fn parses_disabled() {
        assert_eq!(aof_status_from_info(&info(0, 0)), (false, false));
    }

    #[test]
    fn missing_fields_read_as_disabled() {
        assert_eq!(aof_status_from_info(""), (false, false));
        assert_eq!(
            aof_status_from_info("# Persistence\r\nloading:0\r\n"),
            (false, false)
        );
    }
}

#[cfg(test)]
mod startup_watch_tests {
    use super::exited_before_listening;
    use tokio::process::Command;

    // Stand-ins for redis-server: `sh` exiting at once is a rejected
    // configuration, `sleep` beside a listener the test owns is a server
    // that came up.

    #[tokio::test]
    async fn a_process_that_exits_first_reports_its_status() {
        // Nothing listens on this port: the only way out is the exit.
        let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = free.local_addr().unwrap().port();
        drop(free);
        let mut child = Command::new("sh").args(["-c", "exit 1"]).spawn().unwrap();

        let status = exited_before_listening(&mut child, port)
            .await
            .expect("an early exit must be reported");
        assert_eq!(status.code(), Some(1));
    }

    #[tokio::test]
    async fn a_listening_port_ends_the_watch_with_the_process_alive() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let mut child = Command::new("sleep").arg("30").spawn().unwrap();

        assert!(exited_before_listening(&mut child, port).await.is_none());
        assert!(
            child.try_wait().unwrap().is_none(),
            "the process must be left running"
        );
        child.kill().await.unwrap();
    }
}

#[cfg(test)]
mod nudge_tests {
    use super::{aof_nudge, AofNudge};

    #[test]
    fn manifest_wins_over_everything() {
        assert_eq!(aof_nudge(true, false, false), AofNudge::Done);
        assert_eq!(aof_nudge(true, true, true), AofNudge::Done);
    }

    #[test]
    fn disabled_gets_enabled() {
        assert_eq!(aof_nudge(false, false, false), AofNudge::EnableAof);
    }

    #[test]
    fn running_rewrite_is_left_alone() {
        assert_eq!(aof_nudge(false, true, true), AofNudge::Wait);
    }

    #[test]
    fn dead_rewrite_child_gets_a_new_attempt() {
        // Enabled, idle, no manifest: the state a failed child leaves behind,
        // where CONFIG SET is a no-op and only BGREWRITEAOF makes progress.
        assert_eq!(aof_nudge(false, true, false), AofNudge::StartRewrite);
    }
}
