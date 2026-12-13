//! Entrypoint for the Redis + Sentinel container.
//!
//! Responsibilities:
//!   1. Parse and validate configuration from environment variables.
//!   2. Generate redis.conf (always; picks up env-var changes on restart).
//!   3. Generate sentinel.conf only on first boot — Sentinel rewrites it after
//!      failovers so the new master address survives container restarts.
//!   4. Spawn redis-server and (if SENTINEL_ENABLED) redis-sentinel.
//!   5. Run an HTTP health server on HEALTH_PORT for HAProxy to probe.
//!   6. Supervise both processes; exit the container if either dies, and
//!      exit non-zero when the ghost-master watcher asks for a restart so
//!      the boot-time sanitizer can run.

use anyhow::{Context, Result};
use common::{init_logging, RailwayEnv, Telemetry, TelemetryEvent};
use redis_sentinel::{
    atomic_write::write_atomic,
    boot_role::{
        boot_master_for_this_boot, empty_primary_boot_guard, BootMaster, EmptyPrimaryBoot,
        EMPTY_PRIMARY_GUARD_ENV,
    },
    config::{data_dir_is_on_volume, Config},
    demote_on_shutdown::DemoteTarget,
    ghost_master, health_server, link_heal, peer_pins,
    process_manager::{
        enable_aof_after_rdb_load, spawn_redis, spawn_sentinel, supervise, watch_until_loaded,
    },
    quorum, rdb_owner,
    redis_conf::{
        boot_password, generate_redis_conf, needs_rdb_to_aof_migration, persisted_requirepass,
        quarantine_abandoned_aof_dir, quarantine_manifestless_aof_dir, quarantine_stale_aof_dir,
        BootPassword,
    },
    sentinel_auth,
    sentinel_conf::{conf_requires_auth, generate_sentinel_conf},
    sentinel_retrofit, sync_gate,
};
use std::fs;
use std::path::Path;
use tracing::info;

#[tokio::main]
async fn main() -> Result<()> {
    let _guard = init_logging("redis-wrapper");

    let mut config = Config::from_env().context("invalid configuration")?;
    let telemetry = tokio::task::spawn_blocking(|| Telemetry::from_env("redis-ha")).await?;

    // Which password this node runs with — see `redis_conf::boot_password`.
    //
    // A Sentinel node keeps the one already persisted on the volume, not
    // whatever REDIS_PASSWORD holds right now. The platform's contract for
    // database services is that editing a credential variable does NOT rotate
    // the live credential (the dashboard's variable editor warns exactly
    // that), and half-applying an edit here is worse than not applying it:
    // sentinel.conf is written once at first boot and owned by Sentinel
    // afterwards, so a regenerated redis.conf carrying a new password strands
    // every Sentinel (outbound auth-pass) and every wrapper watcher (health
    // server, link-heal, quorum-sync) on the old one — a full write outage
    // through /role going 503 on every node, with Redis itself perfectly
    // healthy. Pinning to the persisted requirepass keeps the whole node
    // coherent; the cluster rotates through `/credentials/rotate`, which
    // updates the persisted conf, and that is honored here on the next boot.
    //
    // A standalone node has none of that to strand — no Sentinel, no peers,
    // no sentinel.conf — so it applies the variable: a redeploy after a
    // REDIS_PASSWORD change rotates the password, as the bitnami lineage this
    // image replaced always did. That is the behavior the dashboard's
    // Regenerate relied on for Redis before backboard rotated the live server
    // itself (`CONFIG SET requirepass` + `CONFIG REWRITE`, then the variable
    // upsert and redeploy — railwaydotcom/monorepo#443); either way the
    // rewritten conf and the variable agree on the next boot. The e2e
    // `t_standalone_variable_edit_rotates_on_redeploy` and
    // `t_config_rewrite_rotation_is_honored_on_reboot` guard the standalone
    // side, `t_password_variable_edit_does_not_rotate` the Sentinel side.
    //
    // A fresh volume (scale-up, conversion) has no conf and takes the
    // variable as-is — so after an unapplied variable edit, a NEW Sentinel
    // node joins with the new value and cannot authenticate against its
    // peers. The warning below is the durable signal that the variable has
    // drifted from the active password.
    let rotated_at_boot =
        redis_sentinel::credentials::adopt_proven_boot_password(&mut config).await;
    match boot_password(
        persisted_requirepass(&config.data_dir),
        &config.redis_password,
        config.sentinel_enabled,
        rotated_at_boot,
    ) {
        BootPassword::Env => {}
        BootPassword::EnvRotates => {
            info!(
                "REDIS_PASSWORD changed since the last boot; applying it — a standalone node \
                 has no Sentinel or peer that could still hold the previous password"
            );
        }
        BootPassword::PersistedPinned(active_password) => {
            tracing::warn!(
                "The current password in REDIS_PASSWORD doesn't match the database's. This \
                 node keeps using the database's current password. Regenerate the password \
                 from the database's Credentials tab."
            );
            telemetry.send(TelemetryEvent::ComponentError {
                component: "redis-wrapper".to_string(),
                error:
                    "REDIS_PASSWORD variable drifted from the active password; kept the active one"
                        .to_string(),
                context: "startup".to_string(),
            });
            config.redis_password = active_password;
        }
    }

    info!(
        is_primary = config.is_primary(),
        sentinel_enabled = config.sentinel_enabled,
        redis_port = config.redis_port,
        "starting redis-wrapper"
    );

    // The data dir now follows the volume (Config::resolve_data_dir), so the
    // two only diverge when DATA_DIR was set explicitly. A subdirectory of the
    // mount is a legitimate choice; a path outside it is not — the data would
    // live on the container filesystem and vanish on redeploy.
    //
    // This used to `exit(1)` on any divergence, which turned a conversion that
    // merely adopted a root mounted somewhere other than /data into a
    // crashlooping primary. Warn instead: refusing to boot never protected the
    // data, it only removed the node.
    if RailwayEnv::is_railway() {
        let mount = std::env::var("RAILWAY_VOLUME_MOUNT_PATH").unwrap_or_default();
        if !data_dir_is_on_volume(&config.data_dir, &mount) {
            tracing::warn!(
                data_dir = %config.data_dir,
                volume_mount_path = %mount,
                "The data directory is outside the mounted volume, so data won't persist across redeploys. Set DATA_DIR to a path under the volume mount, or unset it, and redeploy."
            );
            telemetry.send(TelemetryEvent::ComponentError {
                component: "redis-wrapper".to_string(),
                error: format!(
                    "data dir {} is outside volume mount {}",
                    config.data_dir, mount
                ),
                context: "startup".to_string(),
            });
        }
    }

    fs::create_dir_all(&config.data_dir).context("failed to create data directory")?;

    // At most one container runs against this dataset at a time: wait for a
    // previous container's supervisor to release the volume before reading
    // or writing anything under it (see volume_lock for the overlap
    // rationale). Fail-stop on timeout — the restart policy retries the
    // boot; two engines on one dataset is the outcome that must not happen.
    // A lock file that cannot be opened keeps the documented fail-open
    // boot, but the lost overlap protection is reported, not just warned.
    match redis_sentinel::volume_lock::acquire_volume_runtime_lock(&config.data_dir)? {
        redis_sentinel::volume_lock::VolumeLockOutcome::Held => {}
        redis_sentinel::volume_lock::VolumeLockOutcome::FailedOpen => {
            let error = format!(
                "could not open the runtime lock file under {}; booting WITHOUT the volume \
                 lock — if a previous container is still alive on this volume, two redis \
                 engines may now touch the same dataset",
                config.data_dir
            );
            tracing::error!("{error}");
            telemetry.send(TelemetryEvent::ComponentError {
                component: "volume-lock".to_string(),
                error,
                context: "startup".to_string(),
            });
        }
    }

    // Who is master right now, according to the best record available at
    // boot: the sentinel.conf Sentinel itself rewrites after every failover,
    // or — on a first boot with no local state — the answer of the peer
    // Sentinels this node is joining. Read before the conf is regenerated,
    // because the regenerated conf is what would otherwise re-impose the
    // deploy-time topology on a node Sentinel has since promoted or demoted.
    let resolution = boot_master_for_this_boot(&config).await;

    // Fail-stop guard, checked before anything is written to the volume: a
    // boot that would claim mastership with no loadable dataset — the peer
    // Sentinels naming this node master on a wiped volume, or a surviving
    // sentinel.conf naming it after the dataset alone was lost — must not
    // fall back to booting an empty master. No failover ever repointed the
    // replicas, so they reconnect and ack — min-replicas-to-write is
    // satisfied — and then full-resync the empty dataset: the documented
    // replication wipe Sentinel does not protect against. Exiting leaves
    // the master down instead; the peers fail over to a replica that still
    // holds the data, and this node's next boot joins the new master as a
    // replica through the peer query.
    match empty_primary_boot_guard(&config, &resolution) {
        EmptyPrimaryBoot::Proceed => {}
        EmptyPrimaryBoot::ProceedAlone => {
            // The refusal's trigger without its recovery: sentinel.conf
            // names this node master over an empty dataset, but no peer
            // sentinel is configured — nothing exists to wipe or to fail
            // over to, and refusing would crash-loop a single-node service
            // until an operator flips the kill switch.
            tracing::warn!(
                "this node's own sentinel.conf names this node ({}) as the current primary \
                 and {} holds no loadable dataset, but no peer sentinels are configured — \
                 there is no replica to protect and nothing to fail over to, so this boot \
                 proceeds as an empty primary",
                config.private_domain,
                config.data_dir
            );
        }
        EmptyPrimaryBoot::Refuse => {
            // Both branches carry the "refusing to boot as an empty master"
            // anchor verbatim — the e2e suite and fleet log searches grep
            // for it.
            let error = if resolution.conf_names_self {
                format!(
                    "refusing to boot as an empty master: this node's own sentinel.conf names \
                     this node ({}) as the current master, but {} holds no loadable dataset — \
                     the dataset was wiped while the conf survived. Booting would have every \
                     replica full-resync the empty dataset and destroy the cluster's data. \
                     This container exits instead; the peer sentinels may fail over to a \
                     data-bearing replica, or an operator can restore the volume's dataset or \
                     set {}=false to accept the empty boot.",
                    config.private_domain, config.data_dir, EMPTY_PRIMARY_GUARD_ENV
                )
            } else {
                format!(
                    "refusing to boot as an empty master: the peer sentinels name this node \
                     ({}) as the current master, but {} holds no loadable dataset — the volume \
                     was wiped or replaced. Booting would have every replica full-resync the \
                     empty dataset and destroy the cluster's data. This container exits so \
                     Sentinel fails over to a data-bearing replica; this node then rejoins as \
                     a replica on a later boot. Set {}=false to override.",
                    config.private_domain, config.data_dir, EMPTY_PRIMARY_GUARD_ENV
                )
            };
            tracing::error!("{error}");
            // One send, before exit: `Telemetry::send` is synchronous with a
            // single bounded transport retry — exactly the emit-then-exit(1)
            // shape it documents for the boot guards. The distinct component
            // lets fleet monitors spot refusal loops without parsing the
            // message.
            telemetry.send(TelemetryEvent::ComponentError {
                component: "empty-master-boot-guard".to_string(),
                error,
                context: "startup".to_string(),
            });
            std::process::exit(1);
        }
    }
    let boot_master = resolution.master;

    // Always regenerate redis.conf so env-var changes take effect on restart.
    // Atomically (tmp + fsync + rename — see `atomic_write`): a torn
    // redis.conf would poison `persisted_requirepass` on the next boot,
    // pinning the node to whatever prefix of the password survived.
    let redis_conf_path = format!("{}/redis.conf", config.data_dir);
    // Before the decision below reads the volume, and before redis.conf is
    // written (its absence is what marks a first boot): an appendonlydir the
    // Bitnami image was told not to use is not this service's dataset. A
    // standalone node only — a cluster member's first boot answers to the
    // empty-primary guard above, which has already read the volume.
    let ran_without_aof =
        !config.sentinel_enabled && redis_sentinel::bitnami_env::ran_without_aof();
    match quarantine_abandoned_aof_dir(&config.data_dir, ran_without_aof) {
        Ok(Some(abandoned)) => tracing::warn!(
            to = %abandoned.display(),
            "REDIS_AOF_ENABLED=no: the previous image did not load the appendonlydir on this \
             volume — moved aside before choosing what to load"
        ),
        Ok(None) => {}
        Err(err) => return Err(err).context(
            "failed to set aside the AOF the previous image did not use; refusing to start Redis",
        ),
    }
    // Decide exactly once, before writing config or moving persistence files.
    // A failed inspection must stop startup rather than guess a data source.
    let adopting_rdb = needs_rdb_to_aof_migration(&config.data_dir)
        .context("cannot safely choose Redis persistence source")?;
    let redis_conf = generate_redis_conf(&config, &boot_master, adopting_rdb);
    let redis_conf = redis_sentinel::credentials::staged_config(
        &redis_conf,
        &config.data_dir,
        &config.redis_password,
    )?;
    write_atomic(Path::new(&redis_conf_path), &redis_conf, None)
        .context("failed to write redis.conf")?;
    info!(path = %redis_conf_path, "wrote redis.conf");

    // Only write sentinel.conf on first boot — Sentinel owns it after that.
    // First boot is also the ONE moment this node's auth posture is decided
    // (`requirepass` cannot be added to a running Sentinel or a preserved
    // conf), so the generation path probes the peers and posture-matches:
    // auth on (reusing the cluster's REDIS_PASSWORD) for a fresh or
    // already-authed cluster, off when joining a cluster that runs open —
    // see `sentinel_auth` for why a mixed-auth cluster cannot vote.
    let sentinel_conf_path = format!("{}/sentinel.conf", config.data_dir);
    let local_sentinel_requires_auth =
        if config.sentinel_enabled && !Path::new(&sentinel_conf_path).exists() {
            let sentinel_password = sentinel_auth::first_boot_sentinel_password(&config).await;
            let sentinel_conf = generate_sentinel_conf(&config, &boot_master, &sentinel_password);
            // Atomic AND durable, unlike redis.conf's every-boot rewrite: this
            // file is written exactly once and preserved forever after, so a
            // torn write here would be permanent — no usable monitor line for
            // the boot-role resolver, the empty-master guard's conf-path arm
            // silently gone, auth resolution reading garbage. The 0600 lands on
            // the temp file BEFORE the rename, so the credential-bearing conf
            // is never more readable than that at its final path.
            write_atomic(Path::new(&sentinel_conf_path), &sentinel_conf, Some(0o600))
                .context("failed to write sentinel.conf")?;
            info!(path = %sentinel_conf_path, "wrote sentinel.conf (first boot)");
            conf_requires_auth(&sentinel_conf)
        } else if config.sentinel_enabled {
            // A preserved conf keeps its posture, except on a boot the
            // platform marks to close an open one — see `sentinel_retrofit`.
            sentinel_retrofit::retrofit_on_marked_boot(&config, &sentinel_conf_path).await;
            info!(path = %sentinel_conf_path, "sentinel.conf exists, preserving");
            fs::read_to_string(&sentinel_conf_path)
                .map(|existing| conf_requires_auth(&existing))
                .unwrap_or(false)
        } else {
            false
        };
    // The password to use for THIS wrapper's own connections to the
    // co-located Sentinel — gated on the file, not on the env-derived
    // default. A preserved conf from before Sentinel auth existed has no
    // `requirepass` (it cannot be retrofitted at runtime — see
    // quorum::ensure_announce_identity's doc comment), and AUTHing against
    // a Sentinel that requires none is a hard connection failure in Redis
    // ("Client sent AUTH, but no password is set"), not a harmless no-op.
    // Trusting the default here would turn this image's rollout onto an
    // already-running unauthenticated cluster into an outage of every
    // local watcher (health server, link-heal, quorum-sync,
    // demote-on-shutdown) on top of not even closing the auth gap on that
    // node. When the conf does require auth, the password IS the cluster's
    // REDIS_PASSWORD — the whole point of the reuse.
    let local_sentinel_password = if local_sentinel_requires_auth {
        config.redis_password.clone()
    } else {
        String::new()
    };

    // Supervised health HTTP server: HAProxy's only signal for routing reads
    // and writes, so an unsupervised task dying here silently pulls this
    // node from BOTH backends forever (see health_server module docs).
    // Mirrors link_heal/quorum's respawn shape rather than a bare spawn.
    health_server::spawn(
        config.health_port,
        config.redis_port,
        config.sentinel_port,
        config.redis_password.clone(),
        config.private_domain.clone(),
        config.redis_master_name.clone(),
        local_sentinel_password.clone(),
        config.health_api_credential.clone(),
        telemetry.clone(),
    );

    // The role this boot actually starts in, which is the resolved one — not
    // the env-declared one it can now contradict.
    let role = match &boot_master {
        BootMaster::SelfIsMaster => "master",
        BootMaster::ReplicaOf(..) => "replica",
        BootMaster::NoLocalState if config.is_primary() => "master",
        BootMaster::NoLocalState => "replica",
    };
    telemetry.send(TelemetryEvent::NodeStarted {
        node: RailwayEnv::private_domain(),
        role: role.to_string(),
    });

    // Capture before spawning: whether this boot replicates from another
    // node with nothing loadable of its own (or resumes an earlier boot's
    // unfinished first sync) — the redis.conf just written stamped
    // `replica-priority 0` for exactly that boot, `arm` persists the gate for
    // the boots that may follow, and the watcher below is what lifts it once
    // the first full sync completes.
    let gated_boot = sync_gate::arm(&config, &boot_master);

    if adopting_rdb {
        match quarantine_manifestless_aof_dir(&config.data_dir) {
            Ok(Some(orphaned)) => tracing::warn!(
                to = %orphaned.display(),
                "moved manifest-less appendonlydir aside before AOF migration"
            ),
            Ok(None) => {}
            Err(err) => {
                return Err(err)
                    .context("failed to preserve manifest-less AOF; refusing to start Redis")
            }
        }
        // Mutually exclusive with the branch above, on manifest presence: a
        // loadable AOF the RDB has outlived. It cannot stay where Redis (or
        // the closing rewrite) will find it.
        match quarantine_stale_aof_dir(&config.data_dir) {
            Ok(Some(superseded)) => tracing::warn!(
                to = %superseded.display(),
                "appendonlydir predates the RDB on this volume — moved aside before AOF migration"
            ),
            Ok(None) => {}
            Err(err) => {
                return Err(err)
                    .context("failed to preserve superseded AOF; refusing to start Redis")
            }
        }
    }

    // The adoption decision is made: whatever dump.rdb this boot found is
    // now accounted for — being loaded into the AOF, or already older than
    // the AOF it sits beside. Record it as ours so a boot that finds it
    // unchanged trusts the AOF instead of re-reading the timestamps; the
    // watcher and the exit path keep the record current from here on.
    if let Err(err) = rdb_owner::record(&config.data_dir) {
        tracing::warn!(
            error = %err,
            "could not record the RDB this boot found — a restart falls back to comparing \
             its timestamp against the AOF"
        );
    }

    // Spawn Redis
    let redis_proc = spawn_redis(
        &config.data_dir,
        config.redis_port,
        &config.redis_server_args,
        &telemetry,
    )
    .await?;
    rdb_owner::spawn(config.data_dir.clone());

    // redis.conf carries `appendonly no` for this boot so the adopted RDB is
    // what Redis loads; AOF is turned back on as soon as the load finishes.
    // Runs in the background: a large RDB takes minutes to load, and neither
    // Sentinel startup nor signal handling (supervise) should wait on it —
    // this keeps the startup sequence identical to a non-adopting boot.
    if adopting_rdb {
        info!("adopted dataset has an RDB and no AOF — enabling AOF once it finishes loading");
        let redis_port = config.redis_port;
        let redis_password = config.redis_password.clone();
        let data_dir = config.data_dir.clone();
        let telemetry = telemetry.clone();
        tokio::spawn(async move {
            enable_aof_after_rdb_load(redis_port, &redis_password, &data_dir, &telemetry).await;
        });
    }

    // A first sync in flight is not a failover candidate: lift the gated
    // priority the moment the link first reads `up` — see `sync_gate`.
    if gated_boot {
        sync_gate::spawn(
            config.redis_port,
            config.redis_password.clone(),
            config.data_dir.clone(),
        );
    }

    // Pin every peer's address in /etc/hosts BEFORE Sentinel starts, so
    // even its first lookups come from the file: Sentinel resolves peer
    // hostnames on its main thread with no deadline, and one stalled
    // resolver query freezes it into TILT and pulls this node from the edge
    // — see `peer_pins` for the mechanism and the refresh rules that keep a
    // pin from outliving a peer's address.
    let peer_pin_state = if config.sentinel_enabled {
        let replication_source = match &boot_master {
            BootMaster::ReplicaOf(host, _) => host.clone(),
            _ => String::new(),
        };
        let extra_hosts = [config.replica_of.as_str(), replication_source.as_str()];
        let settings = peer_pins::Settings::from_env(
            &config.sentinel_hosts,
            &config.private_domain,
            &extra_hosts,
            Some(redis_sentinel::sentinel_query::build_redis_url(
                "127.0.0.1",
                config.sentinel_port,
                &local_sentinel_password,
            )),
            &config.redis_master_name,
        );
        let pins = peer_pins::prime(&settings).await;
        Some((settings, pins))
    } else {
        None
    };

    // Spawn Sentinel (colocated)
    let sentinel_proc = if config.sentinel_enabled {
        if rotated_at_boot {
            redis_sentinel::credentials::rewrite_sentinel_password(&config.data_dir)?;
        }
        redis_sentinel::credentials::reconcile_sentinel_boot(&config.data_dir)?;
        Some(spawn_sentinel(&config.data_dir).await?)
    } else {
        None
    };

    // Keep the pins current from here on: new addresses after a peer's
    // redeploy, members a scale-up adds, pins dropped once a removed peer
    // has stayed without an address past the expiry.
    if let Some((settings, pins)) = peer_pin_state {
        peer_pins::spawn(settings, pins);
    }

    // How an in-process watcher asks `supervise` for a restart through the
    // boot path (currently only the ghost-master watcher sends on it).
    let (restart_tx, restart_rx) = tokio::sync::mpsc::channel::<String>(1);

    // Local self-heal for a replica whose replication link is durably down
    // or durably attached to the wrong master — only meaningful with
    // Sentinel colocated, since it is Sentinel's answer that supplies the
    // authoritative fix target.
    if config.sentinel_enabled {
        link_heal::spawn(
            config.data_dir.clone(),
            config.redis_port,
            config.redis_password.clone(),
            config.sentinel_port,
            config.redis_master_name.clone(),
            telemetry.clone(),
            local_sentinel_password.clone(),
        );
        // Keep this Sentinel's odown quorum a majority of the Sentinels it
        // actually knows — and the local Redis's split-brain fence at
        // majority − 1 of them — so scale changes converge without a conf
        // rewrite or redeploy.
        quorum::spawn(
            config.sentinel_port,
            config.redis_port,
            config.redis_password.clone(),
            config.redis_master_name.clone(),
            config.private_domain.clone(),
            local_sentinel_password.clone(),
        );
        // Keep Sentinel's inbound password, outbound `sentinel-pass` and the
        // master's `auth-pass` equal to the pinned data password, so a
        // runtime SET lost to a restart or overwritten by a stale writer
        // converges here instead of stranding a rotation in VERIFY.
        redis_sentinel::credential_reconcile::spawn(
            config.data_dir.clone(),
            config.sentinel_port,
            config.redis_master_name.clone(),
            config.redis_password.clone(),
            local_sentinel_requires_auth,
        );
        // A member that missed a rotation while it was down, and found no
        // peer to prove the new password at boot, adopts it once one answers.
        redis_sentinel::credentials::spawn_returning_member_adoption();
        // Runtime cure for a ghost-mastered cluster: when quorum consensus
        // durably names a master that is not a live member and no node holds
        // the master role, restart through the boot path so the boot-time
        // sanitizer (dead-world quarantine + role re-resolution) runs.
        ghost_master::spawn(
            &config,
            telemetry,
            local_sentinel_password.clone(),
            restart_tx,
        );
    }

    // What a graceful stop needs to trigger its own failover before
    // signaling either child — see `demote_on_shutdown` for the sequence.
    let demote_target = DemoteTarget {
        redis_port: config.redis_port,
        redis_password: config.redis_password.clone(),
        sentinel_port: config.sentinel_port,
        redis_master_name: config.redis_master_name.clone(),
        sentinel_enabled: config.sentinel_enabled,
        local_sentinel_password,
    };

    // Only a service Bitnami ran with AOF off can have an `appendonlydir` on
    // its volume that was never its dataset — see `supervise`.
    let aof_off_load_watch =
        ran_without_aof.then(|| watch_until_loaded(config.redis_port, &config.redis_password));

    // Block until a process exits, we receive a signal, or a watcher asks
    // for a restart through the boot path.
    supervise(
        redis_proc,
        sentinel_proc,
        demote_target,
        restart_rx,
        config.data_dir.clone(),
        aof_off_load_watch,
    )
    .await
}
