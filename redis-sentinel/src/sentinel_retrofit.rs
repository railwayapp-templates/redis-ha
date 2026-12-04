//! Close a preserved OPEN sentinel.conf on a boot the platform marks.
//!
//! A cluster created before Sentinel auth existed keeps an open Sentinel on
//! every node for good: `requirepass` can only land in sentinel.conf before
//! Sentinel starts, and the wrapper preserves the file after first boot (see
//! `sentinel_auth`). Anything on the private network can then send
//! `SENTINEL FAILOVER`, `SET`, `RESET` or `REMOVE`.
//!
//! With [`RETROFIT_ENV`]`=true` a boot that finds such a conf closes it:
//!  1. every peer Sentinel must be ready to talk to a closed one. A peer
//!     that already requires auth is. A peer that is still open is told to
//!     present the password (`SENTINEL CONFIG SET sentinel-pass`, which it
//!     persists); it keeps accepting credential-less links itself. A peer
//!     that does not answer is not ready.
//!  2. only when every peer is ready, this node's conf gets `requirepass`,
//!     `sentinel sentinel-pass` and the default user's password, and
//!     Sentinel starts closed.
//!
//! Step 1 is what lets a cluster convert one node at a time. Open and
//! closed Sentinels exchange votes as long as every one of them PRESENTS
//! the password: a closed one requires it, and an open one ignores the
//! `AUTH` it is sent. What cannot vote is a closed Sentinel next to an open
//! one that presents nothing, and that pair is never created here: if any
//! peer is unreachable this boot stays open and the next marked boot tries
//! again.
//!
//! Nothing happens without the variable, on a conf that already requires
//! auth, on a first boot (that is `sentinel_auth`'s decision), or with the
//! `SENTINEL_AUTH=false` kill switch. A failure at any point leaves the conf
//! as it was: this never stops a boot.

use crate::atomic_write::write_atomic;
use crate::boot_role::{enabled, peer_sentinel_addrs};
use crate::config::Config;
use crate::credentials::rewrite_sentinel;
use crate::redis_conf::quote_conf_value;
use crate::sentinel_auth::SENTINEL_AUTH_ENV;
use crate::sentinel_conf::conf_requires_auth;
use crate::sentinel_query::{build_redis_url, connect, probe_unauthenticated, UnauthedProbe};
use std::path::Path;
use std::time::Duration;
use tokio::time::timeout;
use tracing::{info, warn};

/// Set by the platform on a boot that should close a preserved open conf.
/// Only the literal `true` (trimmed, case-insensitive) turns it on.
pub const RETROFIT_ENV: &str = "SENTINEL_AUTH_RETROFIT";

const PEER_DEADLINE: Duration = Duration::from_secs(3);

fn marked(raw: Option<&str>) -> bool {
    matches!(raw.map(|v| v.trim().to_ascii_lowercase()), Some(v) if v == "true")
}

/// Pure decision: whether this boot may close its preserved conf.
/// `peers_ready` holds one answer per peer Sentinel.
pub fn decide_retrofit(
    marked: bool,
    auth_enabled: bool,
    password: &str,
    conf_requires_auth: bool,
    peers_ready: &[bool],
) -> bool {
    marked
        && auth_enabled
        && !password.is_empty()
        && !conf_requires_auth
        && peers_ready.iter().all(|ready| *ready)
}

/// The conf with `requirepass`, `sentinel sentinel-pass` and the default
/// user's password set, everything Sentinel learned left as it was.
pub fn close_conf(original: &str, password: &str) -> String {
    // `rewrite_sentinel` replaces credential directives where they are and
    // adds `sentinel-pass` next to `requirepass`; an open conf has no
    // `requirepass` to replace, so it is given one first.
    let with_requirepass = format!("requirepass {}\n{}", quote_conf_value(password), original);
    rewrite_sentinel(&with_requirepass, password)
}

/// Whether one peer will talk to this node's Sentinel once it is closed.
async fn peer_ready(host: &str, port: u16, password: &str) -> bool {
    for _ in 0..2 {
        match probe_unauthenticated(host, port, PEER_DEADLINE).await {
            UnauthedProbe::RequiresAuth => return true,
            UnauthedProbe::Open => {
                let Some(mut conn) = connect(&build_redis_url(host, port, ""), PEER_DEADLINE).await
                else {
                    continue;
                };
                let mut set = redis::cmd("SENTINEL");
                set.arg(&["CONFIG", "SET", "sentinel-pass", password]);
                let reply = set.query_async::<String>(&mut conn);
                if matches!(timeout(PEER_DEADLINE, reply).await, Ok(Ok(_))) {
                    return true;
                }
            }
            UnauthedProbe::NoAnswer => {}
        }
    }
    false
}

/// Close this node's preserved sentinel.conf when the boot is marked and
/// every peer is ready. Called before Sentinel starts, only when the conf
/// already exists.
pub async fn retrofit_on_marked_boot(config: &Config, conf_path: &str) {
    if !marked(std::env::var(RETROFIT_ENV).ok().as_deref()) {
        return;
    }
    let Ok(original) = std::fs::read_to_string(conf_path) else {
        return;
    };
    let auth_enabled = enabled(std::env::var(SENTINEL_AUTH_ENV).ok().as_deref());
    let requires_auth = conf_requires_auth(&original);
    if !decide_retrofit(
        true,
        auth_enabled,
        &config.redis_password,
        requires_auth,
        &[],
    ) {
        return;
    }

    let mut peers_ready = Vec::new();
    for (host, port) in peer_sentinel_addrs(config) {
        let ready = peer_ready(&host, port, &config.redis_password).await;
        if !ready {
            warn!(peer = %host, "sentinel auth retrofit: peer sentinel is not ready");
        }
        peers_ready.push(ready);
    }
    if !decide_retrofit(
        true,
        auth_enabled,
        &config.redis_password,
        requires_auth,
        &peers_ready,
    ) {
        warn!("sentinel auth retrofit: not every peer sentinel is ready — this boot stays open");
        return;
    }
    match write_atomic(
        Path::new(conf_path),
        &close_conf(&original, &config.redis_password),
        Some(0o600),
    ) {
        Ok(()) => info!("sentinel auth retrofit: sentinel.conf now requires the password"),
        Err(err) => warn!(error = %err, "sentinel auth retrofit: could not rewrite sentinel.conf"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OPEN_CONF: &str = "port 26379\n\
        sentinel monitor mymaster redis-1 6379 2\n\
        sentinel auth-pass mymaster pw\n\
        user default on nopass sanitize-payload ~* &* +@all\n\
        sentinel known-sentinel mymaster redis-2 26379 abc\n";

    #[test]
    fn only_the_literal_true_marks_a_boot() {
        assert!(marked(Some(" TRUE ")));
        for raw in [None, Some(""), Some("false"), Some("1"), Some("yes")] {
            assert!(!marked(raw), "{raw:?}");
        }
    }

    #[test]
    fn closes_only_when_marked_and_every_peer_is_ready() {
        assert!(decide_retrofit(true, true, "pw", false, &[true, true]));
        assert!(!decide_retrofit(false, true, "pw", false, &[true, true]));
        assert!(!decide_retrofit(true, true, "pw", false, &[true, false]));
    }

    #[test]
    fn never_closes_past_the_kill_switch_an_empty_password_or_a_closed_conf() {
        assert!(!decide_retrofit(true, false, "pw", false, &[]));
        assert!(!decide_retrofit(true, true, "", false, &[]));
        assert!(!decide_retrofit(true, true, "pw", true, &[]));
    }

    #[test]
    fn the_closed_conf_requires_auth_and_keeps_what_sentinel_learned() {
        let closed = close_conf(OPEN_CONF, "pw");
        assert!(conf_requires_auth(&closed));
        assert!(closed.contains("sentinel sentinel-pass \"pw\""));
        assert!(closed.contains("sentinel monitor mymaster redis-1 6379 2"));
        assert!(closed.contains("sentinel known-sentinel mymaster redis-2 26379 abc"));
        // `nopass` on the default user would reopen the port after
        // `requirepass` is read.
        assert!(!closed.contains("nopass"));
        assert!(closed.contains("user default on sanitize-payload ~* &* +@all resetpass #"));
    }
}
