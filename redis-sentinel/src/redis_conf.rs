use crate::boot_role::BootMaster;
use crate::config::Config;

/// How much newer `dump.rdb` must be before it outranks a committed AOF —
/// the fallback for an RDB this image did not write itself (no
/// [`crate::rdb_owner`] marker, or one naming a different file).
///
/// Redis fsyncs the AOF and only afterwards writes the shutdown RDB, so on a
/// node that genuinely runs AOF the RDB is always a few milliseconds newer.
/// The margin keeps that ordering from reading as an abandoned AOF. What it
/// discriminates is a dataset the customer has been persisting via RDB while
/// an AOF written by an earlier image sits untouched beside it — the bitnami
/// lineage with `REDIS_AOF_ENABLED=no`, where the gap is days or years.
///
/// It cannot discriminate idleness: a node that took no writes for longer
/// than this before a clean stop leaves the same shape (fsync touches no
/// mtime, nothing buffered means nothing appended, then the shutdown RDB).
/// That is why an RDB this image's own redis-server wrote never reaches
/// this comparison — the marker settles it first.
const STALE_AOF_MARGIN: std::time::Duration = std::time::Duration::from_secs(600);

/// Whether this boot has to adopt the RDB rather than the AOF.
///
/// Redis loads the AOF, not the RDB, whenever `appendonly yes` is set at
/// startup. Two shapes on the volume make that the wrong source:
///
///  1. A `dump.rdb` with no committed AOF at all — a standalone Redis being
///     adopted as a cluster primary, since Railway's standalone template runs
///     `--save 60 1` with no AOF. Booting `appendonly yes` there starts from
///     an empty AOF and abandons the dataset sitting beside it.
///  2. A `dump.rdb` decisively NEWER than a committed AOF — the bitnami
///     lineage persisting via RDB (`REDIS_AOF_ENABLED=no`) over an AOF from
///     an older image that stopped being written long ago. Trusting the
///     manifest's mere existence there loaded a stale, empty AOF and then
///     overwrote the live `dump.rdb` with it on shutdown (incident
///     2026-09-15: an AOF base from 7.2.5 loaded 0 keys over 57,401).
///
/// One shape is excluded before any timestamp is read: a `dump.rdb` this
/// image's own redis-server wrote — its shutdown save, a BGSAVE, a replica's
/// full-sync transfer — recorded by [`crate::rdb_owner`]. That RDB is a
/// snapshot of a dataset the AOF beside it already holds in full, however
/// long the node idled before it stopped, and the AOF stays the source.
///
/// Either way: start with AOF off, let Redis load the RDB, and switch AOF on
/// at runtime (`CONFIG SET appendonly yes`), which is the documented
/// migration and rewrites the AOF from the in-memory dataset. The losing
/// appendonlydir is renamed aside first, never deleted.
pub fn needs_rdb_to_aof_migration(data_dir: &str) -> std::io::Result<bool> {
    let Some(rdb) = file_metadata(&std::path::Path::new(data_dir).join("dump.rdb"))? else {
        return Ok(false);
    };
    let manifest = std::path::Path::new(data_dir).join("appendonlydir/appendonly.aof.manifest");
    if file_metadata(&manifest)?.is_none() {
        return Ok(true);
    }
    // The manifest, not the directory: `CONFIG SET appendonly yes` commits the
    // rewritten AOF by atomically renaming the manifest into place, so a crash
    // before that commit leaves an appendonlydir with orphan files Redis
    // cannot load. Keying on the directory would skip the migration on the
    // next boot and strand the (still intact) dump.rdb all over again.
    // Our own redis-server wrote this RDB: the AOF beside it is the source,
    // whatever the mtimes say (see STALE_AOF_MARGIN on why they can lie).
    if crate::rdb_owner::owns_rdb(data_dir) {
        return Ok(false);
    }
    let aof = newest_aof_write(data_dir)?;
    Ok(rdb
        .modified()?
        .duration_since(aof)
        .is_ok_and(|gap| gap >= STALE_AOF_MARGIN))
}

/// Read a regular file, distinguishing absence from an unreadable path.
/// Symlinks are not accepted: dangling links must not look like absent data.
fn file_metadata(path: &std::path::Path) -> std::io::Result<Option<std::fs::Metadata>> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() => Ok(Some(meta)),
        Ok(_) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("expected a regular persistence file: {}", path.display()),
        )),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

/// The newest mtime anywhere in `appendonlydir`. Every entry must be read;
/// a partial scan cannot establish which dataset is newer.
///
/// Every file, not just the manifest: the manifest is only rewritten when a
/// rewrite commits, while the incr file is appended continuously. Reading the
/// manifest alone would make a busy AOF node look years stale.
fn newest_aof_write(data_dir: &str) -> std::io::Result<std::time::SystemTime> {
    let aof_dir = std::path::Path::new(data_dir).join("appendonlydir");
    let mut newest = None;
    for entry in std::fs::read_dir(aof_dir)? {
        let path = entry?.path();
        let meta = file_metadata(&path)?.ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "AOF file disappeared while inspecting persistence",
            )
        })?;
        let modified = meta.modified()?;
        newest = Some(newest.map_or(modified, |previous: std::time::SystemTime| {
            previous.max(modified)
        }));
    }
    newest.ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "committed AOF directory is empty",
        )
    })
}

/// Whether a committed (loadable) multi-part AOF exists — the manifest is the
/// atomic commit marker; base/incr files without it are unreadable orphans.
pub fn aof_manifest_exists(data_dir: &str) -> bool {
    std::path::Path::new(data_dir)
        .join("appendonlydir")
        .join("appendonly.aof.manifest")
        .exists()
}

/// Move a manifest-less `appendonlydir` out of the way before an RDB
/// adoption boot.
///
/// A previous adoption that crashed between `CONFIG SET appendonly yes` and
/// the rewrite committing its manifest leaves an appendonlydir Redis cannot
/// load, whose orphan files would collide with the AOF the new boot creates.
/// Renamed aside, never deleted — those files are the only trace of writes
/// accepted in that window. Returns the quarantine path when something moved.
pub fn quarantine_manifestless_aof_dir(
    data_dir: &str,
) -> std::io::Result<Option<std::path::PathBuf>> {
    if file_metadata(&std::path::Path::new(data_dir).join("appendonlydir/appendonly.aof.manifest"))?
        .is_some()
    {
        return Ok(None);
    }
    rename_aof_dir_aside(data_dir, "orphaned")
}

/// Move a committed but superseded `appendonlydir` out of the way before an
/// RDB adoption boot.
///
/// The adoption decision has already established that this AOF
/// stopped being written long before the RDB was last saved. It is loadable,
/// which is what makes it dangerous: leaving it in place lets the AOF rewrite
/// that ends the migration merge into it, and lets any later boot that reads
/// the manifest pick it over the dataset actually in memory. Renamed aside,
/// never deleted — it stays on the volume as evidence.
pub fn quarantine_stale_aof_dir(data_dir: &str) -> std::io::Result<Option<std::path::PathBuf>> {
    if file_metadata(&std::path::Path::new(data_dir).join("appendonlydir/appendonly.aof.manifest"))?
        .is_none()
    {
        return Ok(None);
    }
    rename_aof_dir_aside(data_dir, "superseded")
}

/// Move aside an `appendonlydir` the previous image left on the volume and
/// never loaded, on this image's first boot there.
///
/// A Bitnami service running `REDIS_AOF_ENABLED=no` has `appendonly no` in
/// its config: Redis ignores any `appendonlydir` on the volume and loads
/// `dump.rdb`, or starts empty when it keeps none. This image boots
/// `appendonly yes`, and Redis then loads a committed AOF over everything
/// else. `needs_rdb_to_aof_migration` catches that only when a `dump.rdb`
/// sits beside the AOF and is newer by its margin. A service that persists
/// nothing has no `dump.rdb` to compare: the first boot after the platform
/// moved it here loaded an AOF abandoned months earlier — old data served as
/// current — or, when that AOF no longer parsed, never came up at all
/// (2026-12-12: an AOF base 265 days old with a bad incr file, redis-server
/// exiting on every launch, the database down until the deploy was rolled
/// back).
///
/// So on that boot the directory is not a data source, committed or not,
/// and the boot loads what a redeploy of the previous image would have
/// loaded. Renamed aside, never deleted.
///
/// First boot only, which is what `redis.conf` in the data dir tells: the
/// wrapper writes it on every boot and Bitnami keeps its own outside the
/// volume. Once this image has run here the `appendonlydir` is its own, and
/// the variable — still set on the service — says nothing about it.
pub fn quarantine_abandoned_aof_dir(
    data_dir: &str,
    previous_image_ran_without_aof: bool,
) -> std::io::Result<Option<std::path::PathBuf>> {
    if !previous_image_ran_without_aof {
        return Ok(None);
    }
    if file_metadata(&std::path::Path::new(data_dir).join("redis.conf"))?.is_some() {
        return Ok(None);
    }
    rename_aof_dir_aside(data_dir, "abandoned")
}

/// Move aside an `appendonlydir` redis-server has just refused to load, on a
/// standalone service whose Bitnami image ran with AOF off.
///
/// `quarantine_abandoned_aof_dir` covers this image's first boot on a volume.
/// It cannot cover a volume where a boot already failed: `redis.conf` is on
/// it, so the next boot is not a first one, the abandoned AOF is loaded
/// again, and redis-server exits again. Four databases were in that state
/// after 2026-12-12 — each needed someone to delete a file by hand before
/// any build of this image could start there.
///
/// So the failure itself is the trigger, whatever boot it happens on:
/// redis-server stopped, `redis-check-aof` confirms the AOF is why, and the
/// service's own variable says Bitnami never read it. The directory is
/// renamed aside, never deleted; the caller then exits so the next start
/// goes through the boot path and loads `dump.rdb` when there is one.
pub fn quarantine_unloadable_aof_dir(
    data_dir: &str,
) -> std::io::Result<Option<std::path::PathBuf>> {
    rename_aof_dir_aside(data_dir, "unloadable")
}

/// Rename `appendonlydir` to `appendonlydir.<reason>-<unix ts>`, or answer
/// `None` when there is no such directory. The timestamp keeps repeat boots
/// from colliding with an earlier quarantine.
fn rename_aof_dir_aside(
    data_dir: &str,
    reason: &str,
) -> std::io::Result<Option<std::path::PathBuf>> {
    let aof_dir = std::path::Path::new(data_dir).join("appendonlydir");
    match std::fs::symlink_metadata(&aof_dir) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "expected appendonlydir to be a directory",
            ))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    }
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let moved = std::path::Path::new(data_dir).join(format!("appendonlydir.{}-{}", reason, ts));
    std::fs::rename(&aof_dir, &moved)?;
    Ok(Some(moved))
}

/// The master this boot replicates from, or `None` when it starts as one.
///
/// `boot_master` is Sentinel's own persisted answer, which wins over
/// `REPLICA_OF` whenever it has one — see `crate::boot_role`. `NoLocalState`
/// is the first-boot/fallback path and reproduces the env-only behavior
/// exactly.
pub(crate) fn replicate_from(config: &Config, boot_master: &BootMaster) -> Option<(String, u16)> {
    match boot_master {
        BootMaster::NoLocalState => {
            if config.is_primary() {
                return None;
            }
            // Parse REPLICA_OF as "host:port"
            let parts: Vec<&str> = config.replica_of.splitn(2, ':').collect();
            match (
                parts.first(),
                parts.get(1).and_then(|p| p.parse::<u16>().ok()),
            ) {
                (Some(host), Some(port)) if !host.is_empty() => Some((host.to_string(), port)),
                _ => None,
            }
        }
        // Sentinel says this node is the master: no replicaof, whatever
        // REPLICA_OF says. A promoted node that restarts must not demote
        // itself back onto the node it was promoted over.
        BootMaster::SelfIsMaster => None,
        // Sentinel says someone else is: replicate from them, whatever
        // REPLICA_OF says — including on a node deployed as the initial
        // master, which is exactly the post-failover redeploy case.
        BootMaster::ReplicaOf(host, port) => Some((host.clone(), *port)),
    }
}

/// The split-brain fence for a cluster whose sentinel majority is `quorum`:
/// majority − 1, floored at 1 so the fence never switches itself off.
///
/// Why majority − 1 is exactly the safe value: in a partition, only the side
/// holding a sentinel majority can elect a new master. The old master's side
/// then holds at most (membership − majority) other nodes, i.e. at most
/// majority − 2 replicas (odd membership) — strictly fewer than this fence
/// requires, so it stops accepting writes. Any lower value re-opens the
/// two-writer window; any higher value fences the master on replica crashes
/// a failover could never be elected from anyway.
pub fn min_replicas_to_write(sentinel_quorum: u32) -> u32 {
    sentinel_quorum.saturating_sub(1).max(1)
}

/// Which password this boot runs with, decided once before redis.conf is
/// regenerated.
#[derive(Debug, PartialEq, Eq)]
pub enum BootPassword {
    /// `REDIS_PASSWORD` as-is: a fresh volume, a variable that matches the
    /// volume, or a rotation this boot already proved against the cluster.
    Env,
    /// Standalone node whose variable changed since the last boot: the
    /// variable is applied, so a redeploy rotates the password — what the
    /// bitnami lineage this image replaced always did, and what the
    /// dashboard's Regenerate relied on for Redis. Nothing else on a
    /// standalone node holds the previous password (no Sentinel, no peers,
    /// no sentinel.conf), so there is nothing a half-applied edit could
    /// strand.
    EnvRotates,
    /// Sentinel node whose variable drifted: the persisted password stays.
    /// sentinel.conf and every peer still carry it, and regenerating
    /// redis.conf with the new value would strand them all (see the pin's
    /// comment in the wrapper). Carries the persisted value.
    PersistedPinned(String),
}

/// `persisted` is the `requirepass` of the previous boot's redis.conf,
/// `rotated_at_boot` whether a staged or variable password was already
/// proven against a live Sentinel and primary this boot.
pub fn boot_password(
    persisted: Option<String>,
    env_password: &str,
    sentinel_enabled: bool,
    rotated_at_boot: bool,
) -> BootPassword {
    match persisted {
        Some(active) if active != env_password && !rotated_at_boot => {
            if sentinel_enabled {
                BootPassword::PersistedPinned(active)
            } else {
                BootPassword::EnvRotates
            }
        }
        _ => BootPassword::Env,
    }
}

/// The `requirepass` a previous boot's generated redis.conf carries,
/// unquoted. None on a fresh volume (no conf yet), when the line is absent,
/// or when the value is empty. Only the wrapper's own generated conf — or
/// Redis's `CONFIG REWRITE` of it, which writes the same escaping — is ever
/// parsed here, so the quoting dialect is exactly `quote_conf_value`'s.
pub fn persisted_requirepass(data_dir: &str) -> Option<String> {
    let conf = std::fs::read_to_string(format!("{}/redis.conf", data_dir)).ok()?;
    parse_requirepass(&conf).filter(|p| !p.is_empty())
}

fn parse_requirepass(conf: &str) -> Option<String> {
    for line in conf.lines() {
        let mut fields = line.trim().splitn(2, char::is_whitespace);
        if !matches!(fields.next(), Some(kw) if kw.eq_ignore_ascii_case("requirepass")) {
            continue;
        }
        let Some(value) = fields.next() else { continue };
        return Some(unquote_conf_value(value.trim()));
    }
    None
}

/// Inverse of [`quote_conf_value`]: strips the surrounding quotes and the
/// `\\`/`\"` escapes. An unquoted value (a hand-edited conf) passes through
/// as-is.
pub(crate) fn unquote_conf_value(value: &str) -> String {
    let Some(inner) = value.strip_prefix('"').and_then(|v| v.strip_suffix('"')) else {
        return value.to_string();
    };
    let mut out = String::with_capacity(inner.len());
    let mut chars = inner.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            if let Some(escaped) = chars.next() {
                out.push(escaped);
            }
        } else {
            out.push(ch);
        }
    }
    out
}

/// Renders `value` as a double-quoted config-file token, safe for any byte
/// value a password could actually contain — space, `#`, a bare `'` or `"`,
/// all of which corrupt or truncate an unquoted `requirepass`/`masterauth`
/// line (worst case: everything after a stray `#` silently becomes a
/// comment, and the node boots with no password at all). Backslash and
/// double-quote — the two characters that let a crafted value escape the
/// quotes and inject a second directive onto the same line — are
/// backslash-escaped; every other byte passes through unchanged inside the
/// quotes. Redis's own config parser (`sdssplitargs`, shared by redis.conf
/// and sentinel.conf, and what `CONFIG REWRITE` itself both reads and
/// writes) decodes exactly this escaping. Always quoting — not just when the
/// value looks like it needs it — means one code path instead of a
/// "does this need quoting" branch to get wrong.
///
/// A password can carry any of this: conversion adopts whatever
/// `REDIS_PASSWORD` the standalone service already had, which the customer
/// set, not this image.
pub fn quote_conf_value(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            _ => out.push(ch),
        }
    }
    out.push('"');
    out
}

pub fn generate_redis_conf(
    config: &Config,
    boot_master: &BootMaster,
    adopting_rdb: bool,
) -> String {
    let mut lines: Vec<String> = vec![
        format!("port {}", config.redis_port),
        format!("requirepass {}", quote_conf_value(&config.redis_password)),
        "protected-mode yes".to_string(),
        // Persist data to the volume. Deliberately off for this one boot when
        // adopting an RDB-only dataset — enabled at runtime once the RDB is
        // loaded (see needs_rdb_to_aof_migration).
        if adopting_rdb {
            "appendonly no".to_string()
        } else {
            "appendonly yes".to_string()
        },
        "appendfsync everysec".to_string(),
        format!("dir {}", config.data_dir),
        // Log to stdout so Railway captures it
        "logfile \"\"".to_string(),
        "loglevel notice".to_string(),
        // Allow replication from any host on the private network. Railway's
        // private network is IPv6 (fd12::... hostnames) — binding only 0.0.0.0
        // leaves Redis unreachable from any peer connecting over it.
        "bind 0.0.0.0 ::".to_string(),
        // Announce this node's stable private hostname (not its IP, which changes on
        // redeploy) to the master/replicas during replication handshake. The "ip" name
        // is legacy — the field accepts any string, including a hostname.
        format!("replica-announce-ip {}", config.private_domain),
        format!("replica-announce-port {}", config.redis_port),
        "cluster-preferred-endpoint-type hostname".to_string(),
        // Sized for full resyncs, not partial ones: the 1MB repl-backlog-size
        // default forces a FULL resync on any disconnect longer than it takes
        // to fill 1MB of writes, and the default client-output-buffer-limit
        // for replicas (256mb hard / 64mb soft-60s) lets that same resync
        // blow its own output buffer mid-transfer on anything but a small
        // dataset — either one turns a short blip into a resync loop instead
        // of a completed one. Stamped on every boot, standalone included: a
        // reverted-HA root keeps this image and may gain replicas again
        // later, and both directives are inert without any.
        format!("repl-backlog-size {}", config.repl_backlog_size),
        format!(
            "client-output-buffer-limit replica {}",
            config.client_output_buffer_limit_replica
        ),
    ];

    // Absent when no cgroup memory limit could be detected and no
    // MAXMEMORY_MB override was set — Redis then has no ceiling, same as
    // every boot before this existed. The policy defaults to `noeviction`:
    // this dataset backs correctness-sensitive uses (queues, idempotency
    // keys, rate limits), so silently discarding a live key under memory
    // pressure is worse than failing the write that would have crossed the
    // ceiling. A cache dataset opts in to eviction with MAXMEMORY_POLICY
    // (validated in Config) — set on every data node, because eviction runs
    // on whichever node currently holds the master role: a policy set only
    // on today's master stops evicting at the first failover. See
    // Config::maxmemory_bytes for why 75%, not 100%.
    if let Some(bytes) = config.maxmemory_bytes {
        lines.push(format!("maxmemory {bytes}"));
        lines.push(format!("maxmemory-policy {}", config.maxmemory_policy));
    }

    if config.sentinel_enabled {
        // Split-brain fence: master stops accepting writes when the replicas
        // still acking it drop below the count a majority-side partition
        // would leave it. Sized from the stamped quorum (majority − 1): 1 on
        // a 3-node cluster, 2 on 5, 3 on 7. A fixed 1 only fences a FULLY
        // isolated master — on a 5-node cluster a partition that traps one
        // replica with the old master leaves both sides writable until the
        // network heals, and everything the old side accepted is discarded.
        // The quorum-sync watcher keeps this converged with the live
        // membership at runtime; this is the boot-time stamp.
        //
        // HA boots only: a standalone boot (SENTINEL_ENABLED unset — e.g. a
        // root whose HA template was reverted, which keeps this image) has no
        // replicas by definition, so the fence would permanently reject every
        // write with NOREPLICAS.
        lines.push(format!(
            "min-replicas-to-write {}",
            min_replicas_to_write(config.sentinel_quorum)
        ));
        // The lag bound is the dual-writer window: during a partition the
        // isolated master keeps accepting writes until it stops seeing ACKs
        // from enough replicas for this many seconds, while the healthy
        // majority is running its own SENTINEL_DOWN_AFTER_MS clock toward
        // promoting a replacement. This must not exceed that down-after
        // window (5s default) — any larger and every partition guarantees a
        // dual-writer window longer than Sentinel's own failover trigger,
        // and everything the isolated side accepts in it is discarded on
        // heal.
        lines.push(format!(
            "min-replicas-max-lag {}",
            config.min_replicas_max_lag_secs
        ));
    }

    // Every node carries the master password, not just the ones deployed as
    // replicas: Sentinel demotes an old master into a replica in place, and a
    // node that has no masterauth when that happens can never complete the
    // handshake ("MASTER aborted replication with an error: NOAUTH
    // Authentication required"). It keeps reporting role:slave while serving a
    // dataset frozen at the moment it lost the master role — and stays
    // eligible for a later promotion, which is how that stale dataset becomes
    // the cluster's. Inert on a master, which never reads it.
    lines.push(format!(
        "masterauth {}",
        quote_conf_value(&config.redis_password)
    ));

    if let Some((host, port)) = replicate_from(config, boot_master) {
        lines.push(format!("replicaof {} {}", host, port));
    }

    // Sync gate: a replica boot that holds no loadable dataset is not a
    // failover candidate until its first full sync completes. Sentinel's
    // selection never checks whether a replica finished syncing, so without
    // this a master that dies mid-transfer is replaced by an EMPTY node and
    // the whole cluster — the returning master included — syncs the empty
    // dataset from it. Priority 0 is Sentinel's own "never promote"; the
    // sync-gate watcher lifts it to the default once the link first reads
    // `up`. Boots over an existing dataset, and master boots, are never
    // gated. See `sync_gate` for the full rationale.
    if crate::sync_gate::boot_is_gated(config, boot_master) {
        lines.push(format!(
            "replica-priority {}",
            crate::sync_gate::GATED_PRIORITY
        ));
    }

    lines.join("\n") + "\n"
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    fn needs_rdb_to_aof_migration(data_dir: &str) -> bool {
        super::needs_rdb_to_aof_migration(data_dir).unwrap()
    }

    fn generate_redis_conf(config: &Config, boot_master: &BootMaster) -> String {
        super::generate_redis_conf(
            config,
            boot_master,
            needs_rdb_to_aof_migration(&config.data_dir),
        )
    }

    fn config_at(data_dir: &str) -> Config {
        let mut config = Config::for_tests();
        config.data_dir = data_dir.to_string();
        config
    }

    fn write_rdb(dir: &std::path::Path) {
        fs::write(dir.join("dump.rdb"), b"REDIS0011fake").unwrap();
    }

    fn write_manifestless_aof_dir(dir: &std::path::Path) {
        let aof = dir.join("appendonlydir");
        fs::create_dir_all(&aof).unwrap();
        fs::write(aof.join("appendonly.aof.1.incr.aof"), b"orphan").unwrap();
    }

    fn write_aof_manifest(dir: &std::path::Path) {
        let aof = dir.join("appendonlydir");
        fs::create_dir_all(&aof).unwrap();
        fs::write(
            aof.join("appendonly.aof.manifest"),
            b"file appendonly.aof.1.base.rdb seq 1 type b\n",
        )
        .unwrap();
    }

    /// Backdate every file in `appendonlydir` by `age`, the way a volume
    /// whose AOF stopped being written looks on disk.
    fn age_aof_files(dir: &std::path::Path, age: std::time::Duration) {
        let when = std::time::SystemTime::now() - age;
        for entry in fs::read_dir(dir.join("appendonlydir")).unwrap().flatten() {
            fs::File::options()
                .write(true)
                .open(entry.path())
                .unwrap()
                .set_times(fs::FileTimes::new().set_modified(when))
                .unwrap();
        }
    }

    // --- needs_rdb_to_aof_migration: every branch ---

    // --- boot_password: the pin applies to Sentinel nodes only ---

    #[test]
    fn fresh_volume_takes_the_variable_in_either_mode() {
        assert_eq!(boot_password(None, "pw", true, false), BootPassword::Env);
        assert_eq!(boot_password(None, "pw", false, false), BootPassword::Env);
    }

    #[test]
    fn matching_variable_is_a_plain_boot() {
        assert_eq!(
            boot_password(Some("pw".into()), "pw", true, false),
            BootPassword::Env
        );
        assert_eq!(
            boot_password(Some("pw".into()), "pw", false, false),
            BootPassword::Env
        );
    }

    #[test]
    fn sentinel_node_keeps_the_persisted_password_over_a_drifted_variable() {
        assert_eq!(
            boot_password(Some("old".into()), "edited", true, false),
            BootPassword::PersistedPinned("old".into())
        );
    }

    #[test]
    fn standalone_node_applies_the_edited_variable() {
        assert_eq!(
            boot_password(Some("old".into()), "edited", false, false),
            BootPassword::EnvRotates
        );
    }

    #[test]
    fn a_rotation_proven_at_boot_is_not_drift() {
        assert_eq!(
            boot_password(Some("old".into()), "staged", true, true),
            BootPassword::Env
        );
    }

    #[test]
    fn fresh_volume_needs_no_migration() {
        let dir = tempdir().unwrap();
        assert!(!needs_rdb_to_aof_migration(dir.path().to_str().unwrap()));
    }

    #[test]
    fn rdb_only_needs_migration() {
        // The adoption case: a standalone Railway redis persists via RDB only.
        let dir = tempdir().unwrap();
        write_rdb(dir.path());
        assert!(needs_rdb_to_aof_migration(dir.path().to_str().unwrap()));
    }

    #[test]
    fn rdb_with_manifestless_aof_dir_still_needs_migration() {
        // The crash window: a previous attempt died between CONFIG SET and the
        // manifest commit. Keying on the directory instead of the manifest
        // would skip the migration here and strand the dump.rdb again.
        let dir = tempdir().unwrap();
        write_rdb(dir.path());
        write_manifestless_aof_dir(dir.path());
        assert!(needs_rdb_to_aof_migration(dir.path().to_str().unwrap()));
    }

    #[test]
    fn rdb_with_committed_aof_needs_no_migration() {
        // Post-migration boots: the manifest exists, the AOF is the source.
        let dir = tempdir().unwrap();
        write_rdb(dir.path());
        write_aof_manifest(dir.path());
        assert!(!needs_rdb_to_aof_migration(dir.path().to_str().unwrap()));
    }

    #[test]
    fn aof_without_rdb_needs_no_migration() {
        // A bitnami-lineage volume that always ran AOF, or any AOF-only node.
        let dir = tempdir().unwrap();
        write_aof_manifest(dir.path());
        assert!(!needs_rdb_to_aof_migration(dir.path().to_str().unwrap()));
    }

    #[test]
    fn an_rdb_that_outlived_its_committed_aof_is_adopted() {
        // The 2026-09-15 incident volume: a bitnami service running
        // REDIS_AOF_ENABLED=no, so `dump.rdb` is the live dataset, beside an
        // AOF last written by a 7.2.5-era image over a year earlier. Trusting
        // the manifest here booted an empty AOF and then overwrote the RDB.
        let dir = tempdir().unwrap();
        write_aof_manifest(dir.path());
        age_aof_files(dir.path(), std::time::Duration::from_secs(434 * 86_400));
        write_rdb(dir.path());
        assert!(needs_rdb_to_aof_migration(dir.path().to_str().unwrap()));
    }

    #[test]
    fn a_live_aof_keeps_its_claim_over_a_shutdown_rdb() {
        // Redis fsyncs the AOF and only then writes the shutdown RDB, so a
        // healthy AOF node always leaves the RDB marginally newer. That
        // ordering must not read as an abandoned AOF.
        let dir = tempdir().unwrap();
        write_aof_manifest(dir.path());
        age_aof_files(dir.path(), std::time::Duration::from_secs(2));
        write_rdb(dir.path());
        assert!(!needs_rdb_to_aof_migration(dir.path().to_str().unwrap()));
    }

    #[test]
    fn freshness_comes_from_the_newest_aof_file_not_the_manifest() {
        // The manifest is only rewritten when a rewrite commits; the incr
        // file is appended continuously. Reading the manifest alone would
        // make a busy node look stale and hand the dataset to an older RDB.
        let dir = tempdir().unwrap();
        write_aof_manifest(dir.path());
        age_aof_files(dir.path(), std::time::Duration::from_secs(434 * 86_400));
        write_rdb(dir.path());
        fs::write(
            dir.path().join("appendonlydir/appendonly.aof.1.incr.aof"),
            b"recent write",
        )
        .unwrap();
        assert!(!needs_rdb_to_aof_migration(dir.path().to_str().unwrap()));
    }

    #[test]
    fn an_rdb_this_image_wrote_never_displaces_its_own_aof() {
        // This image's own quiet restart: no writes for half an hour, then a
        // clean stop. Redis fsyncs the AOF (no mtime change), appends
        // nothing, then writes the shutdown RDB — the same on-disk shape as
        // an abandoned AOF, half an hour "stale". The exit path recorded the
        // RDB as ours, so the AOF keeps its claim and no re-adoption fires.
        let dir = tempdir().unwrap();
        write_aof_manifest(dir.path());
        age_aof_files(dir.path(), std::time::Duration::from_secs(30 * 60));
        write_rdb(dir.path());
        crate::rdb_owner::record(dir.path().to_str().unwrap()).unwrap();
        assert!(!needs_rdb_to_aof_migration(dir.path().to_str().unwrap()));
    }

    #[test]
    fn the_marker_speaks_only_for_the_rdb_it_recorded() {
        // The customer reverted to an AOF-off image, which kept saving
        // dump.rdb for a year, then re-patched. Our marker names the RDB we
        // left, not the one now on disk, so freshness decides: adopt.
        let dir = tempdir().unwrap();
        write_aof_manifest(dir.path());
        write_rdb(dir.path());
        crate::rdb_owner::record(dir.path().to_str().unwrap()).unwrap();
        age_aof_files(dir.path(), std::time::Duration::from_secs(434 * 86_400));
        fs::write(
            dir.path().join("dump.rdb"),
            b"REDIS0011saved by the old image",
        )
        .unwrap();
        assert!(needs_rdb_to_aof_migration(dir.path().to_str().unwrap()));
    }

    #[test]
    fn an_unreadable_marker_falls_back_to_freshness() {
        // Garbage where the marker should be answers nothing, and the
        // decision is exactly what it would be with no marker at all.
        let dir = tempdir().unwrap();
        write_aof_manifest(dir.path());
        age_aof_files(dir.path(), std::time::Duration::from_secs(434 * 86_400));
        write_rdb(dir.path());
        fs::write(
            crate::rdb_owner::marker_path(dir.path().to_str().unwrap()),
            "??\n",
        )
        .unwrap();
        assert!(needs_rdb_to_aof_migration(dir.path().to_str().unwrap()));
        age_aof_files(dir.path(), std::time::Duration::from_secs(2));
        assert!(!needs_rdb_to_aof_migration(dir.path().to_str().unwrap()));
    }

    // --- quarantine_manifestless_aof_dir: every branch ---

    #[test]
    fn quarantine_does_nothing_without_an_aof_dir() {
        let dir = tempdir().unwrap();
        let moved = quarantine_manifestless_aof_dir(dir.path().to_str().unwrap()).unwrap();
        assert!(moved.is_none());
    }

    #[test]
    fn quarantine_leaves_a_committed_aof_alone() {
        let dir = tempdir().unwrap();
        write_aof_manifest(dir.path());
        let moved = quarantine_manifestless_aof_dir(dir.path().to_str().unwrap()).unwrap();
        assert!(moved.is_none());
        assert!(dir
            .path()
            .join("appendonlydir/appendonly.aof.manifest")
            .exists());
    }

    #[test]
    fn quarantine_moves_a_manifestless_dir_aside_preserving_contents() {
        let dir = tempdir().unwrap();
        write_manifestless_aof_dir(dir.path());
        let moved = quarantine_manifestless_aof_dir(dir.path().to_str().unwrap())
            .unwrap()
            .expect("should have quarantined");
        // Renamed, not deleted: the orphan incr file is the only trace of
        // writes accepted in the crashed window.
        assert!(!dir.path().join("appendonlydir").exists());
        assert!(moved.join("appendonly.aof.1.incr.aof").exists());
        assert_eq!(
            fs::read(moved.join("appendonly.aof.1.incr.aof")).unwrap(),
            b"orphan"
        );
    }

    // --- quarantine_unloadable_aof_dir ---
    #[test]
    fn unloadable_aof_dir_is_renamed_aside_with_its_files_and_nothing_else_moves() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        std::fs::create_dir(data.join("appendonlydir")).unwrap();
        std::fs::write(data.join("appendonlydir/appendonly.aof.manifest"), "m").unwrap();
        std::fs::write(data.join("dump.rdb"), "rdb").unwrap();
        // A boot already ran here: unlike the first-boot quarantine, this
        // one does not care.
        std::fs::write(data.join("redis.conf"), "conf").unwrap();

        let moved = quarantine_unloadable_aof_dir(data.to_str().unwrap())
            .unwrap()
            .expect("the directory is set aside");

        assert!(moved
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("appendonlydir.unloadable-"));
        assert_eq!(
            std::fs::read_to_string(moved.join("appendonly.aof.manifest")).unwrap(),
            "m"
        );
        assert!(!data.join("appendonlydir").exists());
        assert_eq!(
            std::fs::read_to_string(data.join("dump.rdb")).unwrap(),
            "rdb"
        );
        assert_eq!(
            std::fs::read_to_string(data.join("redis.conf")).unwrap(),
            "conf"
        );
        // Nothing left to move: a second call is a no-op.
        assert!(quarantine_unloadable_aof_dir(data.to_str().unwrap())
            .unwrap()
            .is_none());
    }

    // --- quarantine_abandoned_aof_dir: every branch ---

    fn abandoned(dir: &std::path::Path, ran_without_aof: bool) -> Option<std::path::PathBuf> {
        quarantine_abandoned_aof_dir(dir.to_str().unwrap(), ran_without_aof).unwrap()
    }

    #[test]
    fn an_aof_the_previous_image_ran_without_is_moved_aside_on_first_boot() {
        let dir = tempdir().unwrap();
        write_aof_manifest(dir.path());
        let moved = abandoned(dir.path(), true).expect("should have quarantined");
        assert!(!dir.path().join("appendonlydir").exists());
        assert!(moved.join("appendonly.aof.manifest").exists());
        assert!(moved
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("appendonlydir.abandoned-"));
        // Nothing persisted beside it: the boot starts empty with AOF on,
        // as a redeploy of the previous image would have started.
        assert!(!needs_rdb_to_aof_migration(dir.path().to_str().unwrap()));
    }

    #[test]
    fn with_the_abandoned_aof_aside_a_dump_rdb_is_adopted_whatever_its_age() {
        let dir = tempdir().unwrap();
        // The RDB first: it is not newer than the AOF by any margin, which
        // is the shape the freshness rule reads as "trust the AOF".
        fs::write(dir.path().join("dump.rdb"), b"rdb").unwrap();
        write_aof_manifest(dir.path());
        assert!(!needs_rdb_to_aof_migration(dir.path().to_str().unwrap()));
        assert!(abandoned(dir.path(), true).is_some());
        assert!(needs_rdb_to_aof_migration(dir.path().to_str().unwrap()));
    }

    #[test]
    fn an_aof_the_previous_image_was_running_on_stays() {
        let dir = tempdir().unwrap();
        write_aof_manifest(dir.path());
        assert!(abandoned(dir.path(), false).is_none());
        assert!(dir
            .path()
            .join("appendonlydir/appendonly.aof.manifest")
            .exists());
    }

    #[test]
    fn this_images_own_aof_stays_on_every_later_boot() {
        // The variable is still set on the service after the move; the
        // redis.conf the wrapper wrote on its first boot is what says the
        // appendonlydir is now its own.
        let dir = tempdir().unwrap();
        write_aof_manifest(dir.path());
        fs::write(dir.path().join("redis.conf"), b"appendonly yes\n").unwrap();
        assert!(abandoned(dir.path(), true).is_none());
        assert!(dir
            .path()
            .join("appendonlydir/appendonly.aof.manifest")
            .exists());
    }

    #[test]
    fn an_uncommitted_aof_dir_is_abandoned_too_and_no_dir_is_nothing_to_move() {
        let dir = tempdir().unwrap();
        assert!(abandoned(dir.path(), true).is_none());
        write_manifestless_aof_dir(dir.path());
        let moved = abandoned(dir.path(), true).expect("should have quarantined");
        assert!(moved.join("appendonly.aof.1.incr.aof").exists());
        assert!(!dir.path().join("appendonlydir").exists());
    }

    #[test]
    fn a_redis_conf_that_is_not_a_file_refuses_to_guess() {
        let dir = tempdir().unwrap();
        write_aof_manifest(dir.path());
        fs::create_dir(dir.path().join("redis.conf")).unwrap();
        assert!(quarantine_abandoned_aof_dir(dir.path().to_str().unwrap(), true).is_err());
        assert!(dir.path().join("appendonlydir").exists());
    }

    // --- quarantine_stale_aof_dir: every branch ---

    #[test]
    fn stale_quarantine_does_nothing_without_an_aof_dir() {
        let dir = tempdir().unwrap();
        let moved = quarantine_stale_aof_dir(dir.path().to_str().unwrap()).unwrap();
        assert!(moved.is_none());
    }

    #[test]
    fn stale_quarantine_leaves_a_manifestless_dir_to_the_other_path() {
        // The two quarantines split on manifest presence so exactly one of
        // them fires per adoption boot.
        let dir = tempdir().unwrap();
        write_manifestless_aof_dir(dir.path());
        let moved = quarantine_stale_aof_dir(dir.path().to_str().unwrap()).unwrap();
        assert!(moved.is_none());
        assert!(dir.path().join("appendonlydir").exists());
    }

    #[test]
    fn stale_quarantine_moves_a_committed_dir_aside_preserving_contents() {
        let dir = tempdir().unwrap();
        write_aof_manifest(dir.path());
        let moved = quarantine_stale_aof_dir(dir.path().to_str().unwrap())
            .unwrap()
            .expect("should have quarantined");
        // Renamed, not deleted: a superseded AOF is still the only record of
        // whatever the older image accepted before it stopped being written.
        assert!(!dir.path().join("appendonlydir").exists());
        assert!(moved.join("appendonly.aof.manifest").exists());
    }

    #[test]
    fn unreadable_aof_entry_refuses_to_choose_instead_of_using_a_partial_scan() {
        let dir = tempdir().unwrap();
        write_aof_manifest(dir.path());
        age_aof_files(dir.path(), std::time::Duration::from_secs(86_400));
        write_rdb(dir.path());
        // A dangling incremental file must not be silently omitted from the
        // freshness scan, even when every readable file looks abandoned.
        std::os::unix::fs::symlink(
            "missing-incremental",
            dir.path().join("appendonlydir/latest.aof"),
        )
        .unwrap();
        assert!(super::needs_rdb_to_aof_migration(dir.path().to_str().unwrap()).is_err());
        assert!(dir.path().join("dump.rdb").exists());
        assert!(dir
            .path()
            .join("appendonlydir/appendonly.aof.manifest")
            .exists());
    }

    #[test]
    fn malformed_persistence_paths_do_not_look_like_absent_data() {
        let dir = tempdir().unwrap();
        fs::create_dir(dir.path().join("dump.rdb")).unwrap();
        assert!(super::needs_rdb_to_aof_migration(dir.path().to_str().unwrap()).is_err());
        fs::remove_dir(dir.path().join("dump.rdb")).unwrap();
        write_rdb(dir.path());
        fs::write(dir.path().join("appendonlydir"), "not a directory").unwrap();
        assert!(super::needs_rdb_to_aof_migration(dir.path().to_str().unwrap()).is_err());
        assert!(quarantine_manifestless_aof_dir(dir.path().to_str().unwrap()).is_err());
    }

    #[test]
    fn a_broken_manifest_is_not_treated_as_an_uncommitted_aof() {
        let dir = tempdir().unwrap();
        write_rdb(dir.path());
        fs::create_dir(dir.path().join("appendonlydir")).unwrap();
        std::os::unix::fs::symlink(
            "missing",
            dir.path().join("appendonlydir/appendonly.aof.manifest"),
        )
        .unwrap();
        let path = dir.path().to_str().unwrap();
        assert!(super::needs_rdb_to_aof_migration(path).is_err());
        assert!(quarantine_manifestless_aof_dir(path).is_err());
        assert!(quarantine_stale_aof_dir(path).is_err());
    }

    #[test]
    fn config_uses_the_captured_decision_after_persistence_changes() {
        let dir = tempdir().unwrap();
        write_aof_manifest(dir.path());
        write_rdb(dir.path());
        let path = dir.path().to_str().unwrap();
        let decision = super::needs_rdb_to_aof_migration(path).unwrap();
        assert!(!decision);
        age_aof_files(dir.path(), std::time::Duration::from_secs(86_400));
        assert!(super::needs_rdb_to_aof_migration(path).unwrap());
        let conf =
            super::generate_redis_conf(&config_at(path), &BootMaster::NoLocalState, decision);
        assert!(conf.contains("appendonly yes\n"));
    }

    // --- generate_redis_conf: every branch ---

    #[test]
    fn fresh_volume_boots_with_aof_on() {
        let dir = tempdir().unwrap();
        let conf = generate_redis_conf(
            &config_at(dir.path().to_str().unwrap()),
            &BootMaster::NoLocalState,
        );
        assert!(conf.contains("appendonly yes"));
        assert!(!conf.contains("appendonly no"));
    }

    #[test]
    fn rdb_adoption_boots_with_aof_off() {
        // AOF at boot would make Redis load an empty AOF and ignore the RDB —
        // this one boot loads the RDB; AOF is enabled at runtime after.
        let dir = tempdir().unwrap();
        write_rdb(dir.path());
        let conf = generate_redis_conf(
            &config_at(dir.path().to_str().unwrap()),
            &BootMaster::NoLocalState,
        );
        assert!(conf.contains("appendonly no"));
    }

    #[test]
    fn crash_remnants_still_boot_with_aof_off() {
        let dir = tempdir().unwrap();
        write_rdb(dir.path());
        write_manifestless_aof_dir(dir.path());
        let conf = generate_redis_conf(
            &config_at(dir.path().to_str().unwrap()),
            &BootMaster::NoLocalState,
        );
        assert!(conf.contains("appendonly no"));
    }

    #[test]
    fn conf_points_redis_at_the_data_dir() {
        let dir = tempdir().unwrap();
        let path = dir.path().to_str().unwrap();
        let conf = generate_redis_conf(&config_at(path), &BootMaster::NoLocalState);
        assert!(conf.contains(&format!("dir {}", path)));
    }

    #[test]
    fn primary_has_no_replicaof() {
        let dir = tempdir().unwrap();
        let conf = generate_redis_conf(
            &config_at(dir.path().to_str().unwrap()),
            &BootMaster::NoLocalState,
        );
        assert!(!conf.contains("replicaof"));
    }

    // Sentinel demotes an old master in place, and the credential has to
    // already be in its config when that happens — there is no second chance:
    // the node reports role:slave, never syncs, and serves the dataset it had
    // when it lost the master role.
    #[test]
    fn every_node_carries_masterauth_including_the_deployed_primary() {
        let dir = tempdir().unwrap();
        let config = config_at(dir.path().to_str().unwrap());
        assert!(config.is_primary());
        assert!(
            generate_redis_conf(&config, &BootMaster::NoLocalState).contains(r#"masterauth "pw""#)
        );
        assert!(
            generate_redis_conf(&config, &BootMaster::SelfIsMaster).contains(r#"masterauth "pw""#)
        );
    }

    #[test]
    fn replica_gets_replicaof_and_masterauth() {
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.replica_of = "master-host:7000".to_string();
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(conf.contains("replicaof master-host 7000"));
        assert!(conf.contains(r#"masterauth "pw""#));
    }

    #[test]
    fn malformed_replica_of_skips_replicaof_but_keeps_masterauth() {
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.replica_of = "master-host".to_string();
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(!conf.contains("replicaof"));
        assert!(conf.contains(r#"masterauth "pw""#));
    }

    #[test]
    fn ha_boot_keeps_the_split_brain_fence() {
        let dir = tempdir().unwrap();
        let conf = generate_redis_conf(
            &config_at(dir.path().to_str().unwrap()),
            &BootMaster::NoLocalState,
        );
        assert!(conf.contains("min-replicas-to-write 1"));
        assert!(conf.contains("min-replicas-max-lag 5"));
    }

    // The lag bound has to stay inside SENTINEL_DOWN_AFTER_MS or the fence
    // stops meaning anything; it comes from the env, not a hardcoded literal.
    #[test]
    fn min_replicas_max_lag_is_configurable_via_env() {
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.min_replicas_max_lag_secs = 3;
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(conf.contains("min-replicas-max-lag 3"));
    }

    // The fence follows the stamped quorum (majority − 1): a 5-node boot
    // (SENTINEL_QUORUM=3) must require 2 acking replicas, or a partition
    // that traps one replica with the old master leaves two writers.
    #[test]
    fn fence_scales_with_the_stamped_quorum() {
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.sentinel_quorum = 3;
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(conf.contains("min-replicas-to-write 2"));
    }

    #[test]
    fn min_replicas_is_majority_minus_one_floored_at_one() {
        assert_eq!(min_replicas_to_write(2), 1); // 3-node cluster
        assert_eq!(min_replicas_to_write(3), 2); // 5-node cluster
        assert_eq!(min_replicas_to_write(4), 3); // 7-node cluster
                                                 // Degenerate stamps never disable the fence outright.
        assert_eq!(min_replicas_to_write(1), 1);
        assert_eq!(min_replicas_to_write(0), 1);
    }

    // Regression: a standalone boot (SENTINEL_ENABLED unset — the state a
    // root is left in after its HA template is reverted, still on this
    // image) has no replicas, so the fence would reject every write with
    // NOREPLICAS forever.
    #[test]
    fn standalone_boot_has_no_split_brain_fence() {
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.sentinel_enabled = false;
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(!conf.contains("min-replicas-to-write"));
        assert!(!conf.contains("min-replicas-max-lag"));
    }

    // --- the resolved boot role overriding REPLICA_OF ---

    // The data-loss case: this node was deployed as a replica of master-host,
    // Sentinel promoted it, and it restarted. Regenerating `replicaof
    // master-host` would demote it back onto the node it was promoted over and
    // full-sync every write since the promotion away.
    #[test]
    fn a_promoted_node_restarting_does_not_demote_itself() {
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.replica_of = "master-host:6379".to_string();
        let conf = generate_redis_conf(&config, &BootMaster::SelfIsMaster);
        assert!(!conf.contains("replicaof"));
    }

    // The dual-master case: deployed as the initial master (REPLICA_OF empty),
    // restarted after a failover elected someone else.
    #[test]
    fn a_deployed_master_follows_sentinel_state_into_replica_role() {
        let dir = tempdir().unwrap();
        let config = config_at(dir.path().to_str().unwrap());
        assert!(config.is_primary());
        let conf = generate_redis_conf(
            &config,
            &BootMaster::ReplicaOf("redis-2.railway.internal".to_string(), 6379),
        );
        assert!(conf.contains("replicaof redis-2.railway.internal 6379"));
        assert!(conf.contains(r#"masterauth "pw""#));
    }

    #[test]
    fn a_replica_follows_sentinel_state_to_the_new_master() {
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.replica_of = "redis-1:6379".to_string();
        let conf =
            generate_redis_conf(&config, &BootMaster::ReplicaOf("redis-3".to_string(), 6380));
        assert!(conf.contains("replicaof redis-3 6380"));
        assert!(!conf.contains("replicaof redis-1"));
    }

    // NoLocalState is the fallback path (first boot, unreadable state, kill
    // switch) and must leave the env-derived topology exactly as it was.
    #[test]
    fn no_local_state_keeps_the_env_topology() {
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.replica_of = "master-host:6379".to_string();
        let as_replica = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(as_replica.contains("replicaof master-host 6379"));
        assert!(as_replica.contains(r#"masterauth "pw""#));

        config.replica_of = String::new();
        let as_primary = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(!as_primary.contains("replicaof"));
    }

    // An unparseable port used to be emitted verbatim (`replicaof host abc`),
    // which redis refuses to parse — the node never starts at all. Dropping
    // the directive at least boots it as a master Sentinel can then reconfigure.
    #[test]
    fn replica_of_with_an_unparseable_port_skips_replicaof() {
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.replica_of = "master-host:abc".to_string();
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(!conf.contains("replicaof"));
        assert!(conf.contains(r#"masterauth "pw""#));
    }

    // --- replication sizing: full-resync and output-buffer protection ---

    #[test]
    fn every_boot_stamps_replication_sizing_defaults() {
        let dir = tempdir().unwrap();
        let conf = generate_redis_conf(
            &config_at(dir.path().to_str().unwrap()),
            &BootMaster::NoLocalState,
        );
        assert!(conf.contains("repl-backlog-size 64mb"));
        assert!(conf.contains("client-output-buffer-limit replica 512mb 128mb 120"));
    }

    // Inert without replicas, but a standalone boot (reverted-HA root) can
    // gain replicas again later on the same image — must not be gated on
    // sentinel_enabled.
    #[test]
    fn standalone_boot_still_stamps_replication_sizing() {
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.sentinel_enabled = false;
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(conf.contains("repl-backlog-size 64mb"));
        assert!(conf.contains("client-output-buffer-limit replica 512mb 128mb 120"));
    }

    #[test]
    fn replication_sizing_is_configurable_via_env() {
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.repl_backlog_size = "256mb".to_string();
        config.client_output_buffer_limit_replica = "1gb 256mb 180".to_string();
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(conf.contains("repl-backlog-size 256mb"));
        assert!(conf.contains("client-output-buffer-limit replica 1gb 256mb 180"));
    }

    // --- maxmemory: absent by default, stamped (with the policy) when set ---

    #[test]
    fn no_maxmemory_directive_when_none_was_detected() {
        let dir = tempdir().unwrap();
        let config = config_at(dir.path().to_str().unwrap());
        assert_eq!(config.maxmemory_bytes, None); // for_tests() default
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(!conf.contains("maxmemory"));
    }

    #[test]
    fn maxmemory_and_noeviction_are_stamped_together_when_set() {
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.maxmemory_bytes = Some(1_610_612_736); // 1.5 GiB
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(conf.contains("maxmemory 1610612736"));
        assert!(conf.contains("maxmemory-policy noeviction"));
    }

    #[test]
    fn maxmemory_is_stamped_on_a_standalone_boot_too() {
        // Same reasoning as replication sizing: a standalone (reverted-HA)
        // root keeps this image and the same OOM exposure.
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.sentinel_enabled = false;
        config.maxmemory_bytes = Some(536_870_912);
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(conf.contains("maxmemory 536870912"));
        assert!(conf.contains("maxmemory-policy noeviction"));
    }

    #[test]
    fn an_opted_in_eviction_policy_is_stamped_instead_of_noeviction() {
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.maxmemory_bytes = Some(1_610_612_736);
        config.maxmemory_policy = "allkeys-lru".to_string();
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(conf.contains("maxmemory-policy allkeys-lru"));
        assert!(!conf.contains("noeviction"));
    }

    // --- quote_conf_value: every branch ---

    #[test]
    fn a_plain_value_is_just_quoted() {
        assert_eq!(quote_conf_value("hunter2"), r#""hunter2""#);
    }

    #[test]
    fn a_backslash_is_escaped() {
        assert_eq!(quote_conf_value(r"pass\word"), r#""pass\\word""#);
    }

    #[test]
    fn a_double_quote_is_escaped() {
        assert_eq!(quote_conf_value(r#"pass"word"#), r#""pass\"word""#);
    }

    #[test]
    fn a_space_and_hash_survive_inside_the_quotes_untouched() {
        // Neither needs escaping once the whole value is quoted — a bare
        // space would otherwise split the token, and a bare "#" would
        // otherwise start a comment.
        assert_eq!(quote_conf_value("pass word#tail"), r#""pass word#tail""#);
    }

    #[test]
    fn an_empty_value_becomes_an_empty_quoted_string() {
        assert_eq!(quote_conf_value(""), r#""""#);
    }

    #[test]
    fn adjacent_backslash_and_quote_each_get_their_own_escape() {
        // The case a naive "escape quotes, then escape backslashes" two-pass
        // implementation gets wrong: escaping backslashes AFTER quotes would
        // re-escape the backslash quote-escaping just added.
        assert_eq!(quote_conf_value(r#"a\"b"#), r#""a\\\"b""#);
    }

    // --- requirepass / masterauth: quoted end to end, via generate_redis_conf ---

    #[test]
    fn requirepass_and_masterauth_are_quoted() {
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.redis_password = "hunter2".to_string();
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(conf.lines().any(|l| l == r#"requirepass "hunter2""#));
        assert!(conf.lines().any(|l| l == r#"masterauth "hunter2""#));
    }

    #[test]
    fn a_password_with_a_hash_and_a_space_does_not_truncate_or_split_the_directive() {
        // Unquoted, this password would comment out everything after "#" on
        // the requirepass line (silently booting with NO password) and split
        // the masterauth line into two malformed tokens. Conversion adopts
        // whatever REDIS_PASSWORD the standalone service already had, so
        // this is a real customer-controlled input.
        let dir = tempdir().unwrap();
        let mut config = config_at(dir.path().to_str().unwrap());
        config.redis_password = "p# w\"ord".to_string();
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(conf.lines().any(|l| l == r#"requirepass "p# w\"ord""#));
        assert!(conf.lines().any(|l| l == r#"masterauth "p# w\"ord""#));
        // Every directive after the password lines is still on its own,
        // intact line — nothing got swallowed into a comment or merged.
        assert!(conf.lines().any(|l| l == "protected-mode yes"));
        assert!(conf.lines().any(|l| l.starts_with("dir ")));
    }

    #[test]
    fn persisted_requirepass_round_trips_a_generated_conf() {
        let dir = tempdir().unwrap();
        let data_dir = dir.path().to_str().unwrap();
        let mut config = config_at(data_dir);
        config.redis_password = "p# w\"or\\d".to_string();
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        std::fs::write(format!("{}/redis.conf", data_dir), conf).unwrap();
        assert_eq!(
            persisted_requirepass(data_dir),
            Some("p# w\"or\\d".to_string())
        );
    }

    #[test]
    fn persisted_requirepass_is_none_on_a_fresh_volume() {
        let dir = tempdir().unwrap();
        assert_eq!(persisted_requirepass(dir.path().to_str().unwrap()), None);
    }

    #[test]
    fn persisted_requirepass_is_none_when_the_line_is_absent_or_empty() {
        let dir = tempdir().unwrap();
        let data_dir = dir.path().to_str().unwrap();
        std::fs::write(format!("{}/redis.conf", data_dir), "port 6379\n").unwrap();
        assert_eq!(persisted_requirepass(data_dir), None);
        std::fs::write(
            format!("{}/redis.conf", data_dir),
            "port 6379\nrequirepass \"\"\n",
        )
        .unwrap();
        assert_eq!(persisted_requirepass(data_dir), None);
        // A bare keyword with no value must not abort the scan or panic.
        std::fs::write(format!("{}/redis.conf", data_dir), "requirepass\n").unwrap();
        assert_eq!(persisted_requirepass(data_dir), None);
    }

    #[test]
    fn persisted_requirepass_accepts_an_unquoted_hand_edited_value() {
        let dir = tempdir().unwrap();
        let data_dir = dir.path().to_str().unwrap();
        std::fs::write(format!("{}/redis.conf", data_dir), "REQUIREPASS hunter2\n").unwrap();
        assert_eq!(persisted_requirepass(data_dir), Some("hunter2".to_string()));
    }

    // --- sync gate stamp ---

    fn ha_replica_config(data_dir: &str) -> Config {
        let mut config = config_at(data_dir);
        config.sentinel_enabled = true;
        config.private_domain = "redis-2.railway.internal".to_string();
        config.replica_of = "redis-1.railway.internal:6379".to_string();
        config
    }

    #[test]
    fn replica_boot_over_an_empty_volume_is_stamped_unpromotable() {
        let dir = tempdir().unwrap();
        let config = ha_replica_config(dir.path().to_str().unwrap());
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(conf.contains("replicaof redis-1.railway.internal 6379\n"));
        assert!(
            conf.contains("\nreplica-priority 0\n"),
            "a first sync in flight must not be promotable: {conf}"
        );
    }

    #[test]
    fn replica_boot_over_a_dataset_keeps_the_default_priority() {
        let dir = tempdir().unwrap();
        write_rdb(dir.path());
        let config = ha_replica_config(dir.path().to_str().unwrap());
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(conf.contains("replicaof redis-1.railway.internal 6379\n"));
        assert!(!conf.contains("replica-priority"), "{conf}");
    }

    #[test]
    fn master_boot_is_never_stamped_unpromotable() {
        let dir = tempdir().unwrap();
        let mut config = ha_replica_config(dir.path().to_str().unwrap());
        config.replica_of = String::new();
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(!conf.contains("replicaof"), "{conf}");
        assert!(!conf.contains("replica-priority"), "{conf}");
        // Sentinel's persisted answer naming this node: same thing.
        let mut replica_env = ha_replica_config(dir.path().to_str().unwrap());
        replica_env.private_domain = "redis-1.railway.internal".to_string();
        let conf = generate_redis_conf(&replica_env, &BootMaster::SelfIsMaster);
        assert!(!conf.contains("replica-priority"), "{conf}");
    }

    #[test]
    fn replica_boot_over_the_startup_manifest_is_stamped_only_while_the_gate_is_pending() {
        // What redis-server leaves behind after one boot with `appendonly yes`
        // and nothing to load: a manifest over an empty base. It counts as a
        // dataset, so only the pending marker can carry the gate across it.
        let dir = tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("appendonlydir")).unwrap();
        std::fs::write(
            dir.path()
                .join("appendonlydir")
                .join("appendonly.aof.manifest"),
            b"file appendonly.aof.1.base.rdb seq 1 type b\n",
        )
        .unwrap();
        let config = ha_replica_config(dir.path().to_str().unwrap());
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(!conf.contains("replica-priority"), "{conf}");

        std::fs::write(
            crate::sync_gate::pending_marker_path(&config.data_dir),
            b"pending\n",
        )
        .unwrap();
        let conf = generate_redis_conf(&config, &BootMaster::NoLocalState);
        assert!(conf.contains("\nreplica-priority 0\n"), "{conf}");
    }

    #[test]
    fn sentinel_answer_naming_another_master_is_gated_like_the_env_replica() {
        // A node deployed as the env-primary, redeployed onto a fresh volume
        // after a failover: Sentinel's answer makes it a replica, and it
        // holds nothing — exactly a first sync in flight.
        let dir = tempdir().unwrap();
        let mut config = ha_replica_config(dir.path().to_str().unwrap());
        config.replica_of = String::new();
        let conf = generate_redis_conf(
            &config,
            &BootMaster::ReplicaOf("redis-3.railway.internal".to_string(), 6379),
        );
        assert!(conf.contains("replicaof redis-3.railway.internal 6379\n"));
        assert!(conf.contains("\nreplica-priority 0\n"), "{conf}");
    }
}
