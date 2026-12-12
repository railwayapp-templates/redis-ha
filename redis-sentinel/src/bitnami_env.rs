//! Three variables carried over from the Bitnami Redis image.
//!
//! The platform moves services off the frozen Bitnami image (`bitnami/redis`,
//! mirrored as `railwayapp/redis`) onto this one, on the same volume and with
//! the same variables. Bitnami applied `REDIS_EXTRA_FLAGS`,
//! `REDIS_PORT_NUMBER` and `REDIS_DISABLE_COMMANDS`; a wrapper that reads a
//! fixed set of variables drops them without a word — the customer's flags
//! gone, the listener back on 6379, the disabled commands enabled again.
//!
//! ## What Bitnami does with them
//! Read from the 8.2.1 release of `bitnami/containers` (`redis-env.sh`,
//! `libredis.sh`, `redis/run.sh`):
//!
//! - `REDIS_EXTRA_FLAGS` — `read -r -a extra_flags <<< "$REDIS_EXTRA_FLAGS"`:
//!   the first line only, split on spaces and tabs, no quoting and no
//!   escapes. The words go on the `redis-server` command line after the
//!   config file, so they win over it.
//! - `REDIS_DISABLE_COMMANDS` — split on commas and blanks, and each entry
//!   becomes `rename-command <entry> ""`: the command is removed for every
//!   client.
//! - `REDIS_PORT_NUMBER` — the `port` directive. Bitnami never reads
//!   `REDIS_PORT`.
//!
//! ## What this image does with them
//! The same, on a standalone node, with two differences.
//!
//! **Sentinel mode ignores all three.** Every node of a cluster has to run
//! one configuration, and only the node converted from a standalone service
//! carries these variables — its replicas and the edge were stamped without
//! them. A flag applied on that node alone stops applying at the first
//! failover, and a port moved on that node alone leaves every peer and
//! HAProxy pointing at the old one. Clusters that carry leftovers of the
//! three therefore keep booting exactly as they did before this module.
//!
//! **Nothing here can stop the database from booting.** `redis-server` exits
//! at once over a directive it does not know, a value it cannot parse or a
//! command name it does not have, and Bitnami crash-loops there. Flags that
//! would break the supervisor are taken out before the launch (see
//! [`SUPERVISOR_OWNED`]); the rest is passed on, and a server that exits
//! before it listens is started again with less ([`ServerArgs::launch_attempts`]).
//!
//! ## `REDIS_AOF_ENABLED`, read once
//! Bitnami writes the variable straight into its config as `appendonly
//! <value>` (default `yes`), so a service that ran with `REDIS_AOF_ENABLED=no`
//! never loaded an `appendonlydir`, whatever sat on its volume. This image
//! always ends up with AOF on and does not take the variable as a setting;
//! it reads it for one decision, on its first boot on a volume: whether an
//! `appendonlydir` found there is the dataset the service was running on
//! ([`ran_without_aof`], `redis_conf::quarantine_abandoned_aof_dir`).

use std::env;
use std::sync::Once;

pub const EXTRA_FLAGS_ENV: &str = "REDIS_EXTRA_FLAGS";
pub const DISABLE_COMMANDS_ENV: &str = "REDIS_DISABLE_COMMANDS";
pub const PORT_NUMBER_ENV: &str = "REDIS_PORT_NUMBER";
pub const AOF_ENABLED_ENV: &str = "REDIS_AOF_ENABLED";

const DEFAULT_REDIS_PORT: u16 = 6379;

/// Directives a flag may not set, because the supervisor decides them and
/// acts on its own answer.
///
/// - `bind`, `requirepass` (and `user default ...`, the same thing by
///   another name — matched in `parse_extra_flags`) — every watcher and the
///   health server reach Redis on `127.0.0.1` with `REDIS_PASSWORD`; the
///   private network needs both address families bound.
/// - `dir`, `dbfilename`, `appendonly`, `appendfilename`, `appenddirname`,
///   `include` — which dataset a boot loads is decided from the files in the
///   data dir under their default names (`redis_conf::needs_rdb_to_aof_migration`),
///   and written into redis.conf as `appendonly yes|no`. A flag that flips
///   it, renames a file or pulls in a file the wrapper never sees makes Redis
///   load a different dataset from the one that decision was made for — the
///   empty-AOF-over-a-live-RDB loss the adoption exists to prevent.
/// - `replicaof`, `slaveof`, `masterauth`, `masteruser`, `replica-announce-*`
///   — replication is what Sentinel mode is for; a standalone node is a
///   master.
/// - `daemonize`, `supervised`, `sentinel` — the supervisor waits on the
///   process it spawned. A daemonizing server exits under it, `supervised
///   upstart` stops itself, and `--sentinel` turns the process into a
///   Sentinel.
///
/// `port` is not here: it is adopted as the listener port instead (see
/// [`resolve_redis_port`]). Everything else is the customer's to tune, and a
/// flag wins over the image's own variable for the same directive
/// (`MAXMEMORY_MB`, `MAXMEMORY_POLICY`, `REPL_BACKLOG_SIZE`, ...), as it won
/// over Bitnami's config file.
const SUPERVISOR_OWNED: [&str; 19] = [
    "appenddirname",
    "appendfilename",
    "appendonly",
    "bind",
    "daemonize",
    "dbfilename",
    "dir",
    "include",
    "masterauth",
    "masteruser",
    "replica-announce-ip",
    "replica-announce-port",
    "replicaof",
    "requirepass",
    "sentinel",
    "slave-announce-ip",
    "slave-announce-port",
    "slaveof",
    "supervised",
];

/// Whether the Bitnami image this service came from ran with AOF off.
///
/// Only the literal `no` did that: Bitnami hands the value to Redis as
/// `appendonly <value>`, Redis reads `yes`/`no` whatever the case, and any
/// other value is a config error the Bitnami container never booted with.
/// Unset or empty is Bitnami's default, `yes`.
pub fn ran_without_aof() -> bool {
    aof_was_off(env::var(AOF_ENABLED_ENV).ok().as_deref())
}

fn aof_was_off(value: Option<&str>) -> bool {
    value.is_some_and(|v| v.trim().eq_ignore_ascii_case("no"))
}

/// What the customer's variables add to the `redis-server` command line.
/// Empty in Sentinel mode and whenever the variables are unset.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ServerArgs {
    /// `REDIS_DISABLE_COMMANDS`, one command name per entry.
    pub disabled_commands: Vec<String>,
    /// `REDIS_EXTRA_FLAGS` as command-line words, without the flags the
    /// supervisor owns.
    pub extra_flags: Vec<String>,
}

/// One command line to try: the words after the config file, and which
/// variables they carry (for the log line that says what was given up).
#[derive(Debug, PartialEq, Eq)]
pub struct LaunchAttempt {
    pub args: Vec<String>,
    pub applied: &'static str,
}

impl ServerArgs {
    pub fn is_empty(&self) -> bool {
        self.disabled_commands.is_empty() && self.extra_flags.is_empty()
    }

    /// The command lines to try, most complete first. The last one is always
    /// bare — the launch every boot had before these variables were read —
    /// so a rejected value costs the customer that value, never the
    /// database.
    ///
    /// With both variables set, each is tried without the other before both
    /// are given up: a typo in a flag must not re-enable the commands the
    /// customer disabled, and a command name this server does not have must
    /// not drop the flags.
    ///
    /// The disabled commands go on the command line, not into redis.conf:
    /// the directive reads the same from either, and this way falling back
    /// means spawning with fewer words instead of rewriting a config file
    /// the rest of the boot has already been decided on.
    pub fn launch_attempts(&self) -> Vec<LaunchAttempt> {
        let disable: Vec<String> = self
            .disabled_commands
            .iter()
            .flat_map(|command| {
                [
                    "--rename-command".to_string(),
                    command.clone(),
                    String::new(),
                ]
            })
            .collect();
        let mut attempts = Vec::new();
        if !disable.is_empty() && !self.extra_flags.is_empty() {
            attempts.push(LaunchAttempt {
                args: [disable.clone(), self.extra_flags.clone()].concat(),
                applied: "REDIS_DISABLE_COMMANDS and REDIS_EXTRA_FLAGS",
            });
        }
        if !disable.is_empty() {
            attempts.push(LaunchAttempt {
                args: disable,
                applied: DISABLE_COMMANDS_ENV,
            });
        }
        if !self.extra_flags.is_empty() {
            attempts.push(LaunchAttempt {
                args: self.extra_flags.clone(),
                applied: EXTRA_FLAGS_ENV,
            });
        }
        attempts.push(LaunchAttempt {
            args: Vec::new(),
            applied: "",
        });
        attempts
    }
}

/// `REDIS_EXTRA_FLAGS`, parsed.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ExtraFlags {
    /// The words to pass to `redis-server`, in the order they were written.
    pub args: Vec<String>,
    /// A valid `--port`, taken out of `args`: the listener port is one value
    /// the whole supervisor shares, so it is resolved once
    /// ([`resolve_redis_port`]) and written into redis.conf.
    pub port: Option<u16>,
    /// Directives taken out because the supervisor owns them, lowercased,
    /// each named once. Names only: a value can be a password.
    pub refused: Vec<String>,
    /// Words that belong to no flag `redis-server` could read.
    pub malformed: usize,
    /// Lines after the first, which Bitnami's `read` never saw.
    pub ignored_lines: usize,
}

/// Splits `REDIS_EXTRA_FLAGS` as Bitnami does and groups the words as
/// `redis-server` does, so a refused flag leaves with its values.
///
/// The grouping is `main()`'s in server.c, unchanged from 7.0.1 to 8.x: a
/// word starting with `--` opens a flag, and the word after a flag's name is
/// its value even when it starts with `--` too. Only `--save` (it then
/// means `save ""`) and `--sentinel` may stand alone before another flag.
pub fn parse_extra_flags(raw: &str) -> ExtraFlags {
    let mut parsed = ExtraFlags::default();
    let mut lines = raw.split('\n');
    let first = lines.next().unwrap_or_default();
    parsed.ignored_lines = lines.filter(|line| !line.trim().is_empty()).count();

    let mut flags: Vec<(String, Vec<String>)> = Vec::new();
    for word in first
        .split([' ', '\t', '\r'])
        .filter(|word| !word.is_empty())
    {
        let opens_flag = word.starts_with("--")
            && flags.last().is_none_or(|(name, values)| {
                !values.is_empty()
                    || name.eq_ignore_ascii_case("save")
                    || name.eq_ignore_ascii_case("sentinel")
            });
        if opens_flag {
            flags.push((word[2..].to_string(), Vec::new()));
        } else if word == "--sentinel" {
            // Here it would be another flag's value — but server.c looks for
            // this exact word anywhere on the command line before it parses
            // anything, and runs as a Sentinel when it finds it.
            note_refused(&mut parsed.refused, "sentinel");
        } else if let Some((_, values)) = flags.last_mut() {
            values.push(word.to_string());
        } else {
            // A value before any flag: redis-server would read it as a
            // config line of its own.
            parsed.malformed += 1;
        }
    }

    for (name, values) in flags {
        let directive = name.to_ascii_lowercase();
        if !is_flag_name(&name) {
            // Not a directive name. Quotes and escapes are refused with it:
            // redis-server unquotes the name, so `--"dir"` is `dir`.
            parsed.malformed += 1 + values.len();
        } else if directive == "port" {
            match values.as_slice() {
                [value] if value.parse::<u16>().is_ok_and(|port| port != 0) => {
                    parsed.port = value.parse().ok();
                }
                _ => note_refused(&mut parsed.refused, "port"),
            }
        } else if SUPERVISOR_OWNED.contains(&directive.as_str())
            || (directive == "user" && values.first().is_some_and(|user| user == "default"))
        {
            // `user default ...` is `requirepass` by another name.
            note_refused(&mut parsed.refused, &directive);
        } else {
            parsed.args.push(format!("--{name}"));
            parsed.args.extend(values);
        }
    }

    // A lone `-` as the last word tells redis-server to read its config from
    // stdin instead of being the value it was written as.
    while parsed.args.last().is_some_and(|word| word == "-") {
        parsed.args.pop();
        parsed.malformed += 1;
    }
    parsed
}

/// Config directive names are letters, digits and hyphens; a module's own
/// are `<module>.<name>`.
fn is_flag_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

fn note_refused(refused: &mut Vec<String>, directive: &str) {
    if !refused.iter().any(|seen| seen == directive) {
        refused.push(directive.to_string());
    }
}

/// `REDIS_DISABLE_COMMANDS`, parsed: the commands to disable, and how many
/// entries could not be command names.
///
/// Split as Bitnami does — commas become blanks, then the first line is cut
/// on blanks. A repeated name is kept once whatever its case: the second
/// `rename-command` of a command the first already removed is a fatal config
/// error, and Bitnami only caught an exact repeat.
pub fn parse_disable_commands(raw: &str) -> (Vec<String>, usize) {
    let mut commands: Vec<String> = Vec::new();
    let mut malformed = 0;
    let first = raw.split('\n').next().unwrap_or_default();
    for entry in first
        .split([',', ' ', '\t', '\r'])
        .filter(|entry| !entry.is_empty())
    {
        if !is_command_name(entry) {
            malformed += 1;
        } else if !commands.iter().any(|seen| seen.eq_ignore_ascii_case(entry)) {
            commands.push(entry.to_string());
        }
    }
    (commands, malformed)
}

/// Command names are letters and digits, with a hyphen in a few
/// (`RESTORE-ASKING`) and dots and underscores in module commands
/// (`FT.SEARCH`, `_FT.DEBUG`). None starts with a hyphen.
fn is_command_name(name: &str) -> bool {
    !name.starts_with('-')
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
}

/// The listener port: `REDIS_PORT` when set, as before; otherwise a `--port`
/// in `REDIS_EXTRA_FLAGS`, otherwise `REDIS_PORT_NUMBER`, otherwise 6379.
///
/// `REDIS_PORT` is this image's own variable and keeps winning — an existing
/// service that sets it resolves exactly as it always did, junk value
/// included. The flag outranks `REDIS_PORT_NUMBER` because it did on Bitnami,
/// where the command line beat the config file. Both Bitnami sources are
/// `None` in Sentinel mode.
///
/// A Bitnami value that cannot be this node's port is skipped with a
/// warning rather than obeyed: `0` (Bitnami's "TLS only", which this image
/// does not serve) leaves Redis without a listener for the supervisor to
/// reach, and the health server's own port leaves one of the two unable to
/// bind.
pub fn resolve_redis_port(
    redis_port: Option<&str>,
    flag_port: Option<u16>,
    port_number: Option<&str>,
    health_port: u16,
    warnings: &mut Vec<String>,
) -> u16 {
    let port_number = port_number.map(str::trim).filter(|raw| !raw.is_empty());
    if let Some(raw) = redis_port.filter(|raw| !raw.is_empty()) {
        let port = raw.parse().unwrap_or(DEFAULT_REDIS_PORT);
        let disagrees = flag_port.is_some_and(|flag| flag != port)
            || port_number.is_some_and(|raw| raw.parse::<u16>().ok() != Some(port));
        if disagrees {
            warnings.push(format!(
                "REDIS_PORT is set and decides the port Redis listens on ({port}); \
                 {PORT_NUMBER_ENV} and a --port in {EXTRA_FLAGS_ENV} are ignored."
            ));
        }
        return port;
    }
    if let Some(port) = flag_port {
        if port != health_port {
            return port;
        }
        warnings.push(format!(
            "--port {port} in {EXTRA_FLAGS_ENV} is the port the health server listens on \
             (HEALTH_PORT); ignoring it."
        ));
    }
    if let Some(raw) = port_number {
        match raw.parse::<u16>() {
            Ok(port) if port != 0 && port != health_port => return port,
            _ => warnings.push(format!(
                "{PORT_NUMBER_ENV}={raw} is not a port Redis can listen on here: it has to be \
                 a number from 1 to 65535 other than HEALTH_PORT. Keeping {DEFAULT_REDIS_PORT}."
            )),
        }
    }
    DEFAULT_REDIS_PORT
}

/// The three variables as this boot applies them.
#[derive(Debug, PartialEq, Eq)]
pub struct BitnamiEnv {
    /// The port Redis listens on.
    pub redis_port: u16,
    pub server_args: ServerArgs,
    /// What was not applied and why, in the words the customer reads in the
    /// service's logs. Directive names and counts only, never a flag's value.
    pub warnings: Vec<String>,
}

impl BitnamiEnv {
    pub fn from_env(sentinel_enabled: bool, health_port: u16) -> Self {
        let var = |name: &str| env::var(name).ok();
        let resolved = Self::resolve(
            sentinel_enabled,
            health_port,
            var("REDIS_PORT").as_deref(),
            var(PORT_NUMBER_ENV).as_deref(),
            var(EXTRA_FLAGS_ENV).as_deref(),
            var(DISABLE_COMMANDS_ENV).as_deref(),
        );
        // Once per process: `Config::from_env` runs again on every watcher
        // reconnect and every health-API request, and the environment it
        // reads cannot change under a running process.
        static REPORTED: Once = Once::new();
        REPORTED.call_once(|| {
            for warning in &resolved.warnings {
                tracing::warn!("{warning}");
            }
        });
        resolved
    }

    fn resolve(
        sentinel_enabled: bool,
        health_port: u16,
        redis_port: Option<&str>,
        port_number: Option<&str>,
        extra_flags: Option<&str>,
        disable_commands: Option<&str>,
    ) -> Self {
        let mut warnings = Vec::new();
        fn set(value: Option<&str>) -> Option<&str> {
            value.filter(|value| !value.trim().is_empty())
        }
        let (port_number, extra_flags, disable_commands) =
            (set(port_number), set(extra_flags), set(disable_commands));

        if sentinel_enabled {
            for (name, value) in [
                (EXTRA_FLAGS_ENV, extra_flags),
                (DISABLE_COMMANDS_ENV, disable_commands),
                (PORT_NUMBER_ENV, port_number),
            ] {
                if value.is_some() {
                    warnings.push(format!(
                        "{name} is set, but it only applies to a standalone Redis. This node \
                         runs with Sentinel, where every node has to share one configuration, \
                         so the variable is ignored."
                    ));
                }
            }
            return Self {
                redis_port: resolve_redis_port(redis_port, None, None, health_port, &mut warnings),
                server_args: ServerArgs::default(),
                warnings,
            };
        }

        let flags = parse_extra_flags(extra_flags.unwrap_or_default());
        if !flags.refused.is_empty() {
            warnings.push(format!(
                "{EXTRA_FLAGS_ENV} sets directives this image manages itself: {}. Those flags \
                 are ignored (the listener, the password, the data directory and persistence \
                 files, replication and how the process runs are the image's); the other \
                 flags are passed to redis-server.",
                flags.refused.join(", ")
            ));
        }
        if flags.malformed > 0 {
            warnings.push(format!(
                "{EXTRA_FLAGS_ENV} has {} word(s) that are not part of any --flag \
                 redis-server could read; ignoring them.",
                flags.malformed
            ));
        }
        if flags.ignored_lines > 0 {
            warnings.push(format!(
                "{EXTRA_FLAGS_ENV} spans several lines; only the first line is read."
            ));
        }

        let (disabled_commands, malformed) =
            parse_disable_commands(disable_commands.unwrap_or_default());
        if malformed > 0 {
            warnings.push(format!(
                "{DISABLE_COMMANDS_ENV} has {malformed} entr(ies) that cannot be command \
                 names; ignoring them."
            ));
        }

        Self {
            redis_port: resolve_redis_port(
                redis_port,
                flags.port,
                port_number,
                health_port,
                &mut warnings,
            ),
            server_args: ServerArgs {
                disabled_commands,
                extra_flags: flags.args,
            },
            warnings,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The words `REDIS_EXTRA_FLAGS` puts on the command line, space-joined.
    #[test]
    fn only_a_literal_no_means_the_bitnami_image_ran_without_aof() {
        assert!(aof_was_off(Some("no")));
        assert!(aof_was_off(Some(" No ")));
        // Bitnami's default, and what an empty variable falls back to.
        assert!(!aof_was_off(None));
        assert!(!aof_was_off(Some("")));
        assert!(!aof_was_off(Some("yes")));
        // `appendonly false` is a config error: no Bitnami container ran on it.
        assert!(!aof_was_off(Some("false")));
        assert!(!aof_was_off(Some("0")));
    }

    fn passed(raw: &str) -> String {
        parse_extra_flags(raw).args.join(" ")
    }

    fn refused(raw: &str) -> String {
        parse_extra_flags(raw).refused.join(" ")
    }

    // --- parse_extra_flags: Bitnami's split ---

    #[test]
    fn flags_are_split_on_spaces_and_tabs() {
        let parsed = parse_extra_flags("  --maxmemory 100mb\t--maxmemory-policy   allkeys-lru ");
        assert_eq!(
            parsed.args,
            ["--maxmemory", "100mb", "--maxmemory-policy", "allkeys-lru"]
        );
        assert_eq!((parsed.refused.len(), parsed.malformed), (0, 0));
    }

    #[test]
    fn quotes_are_not_interpreted() {
        // Bitnami's `read -r -a` has no quoting: the quote characters reach
        // redis-server as part of two separate words.
        let parsed = parse_extra_flags(r#"--notify-keyspace-events "E x""#);
        assert_eq!(parsed.args, ["--notify-keyspace-events", "\"E", "x\""]);
    }

    #[test]
    fn only_the_first_line_is_read() {
        let parsed = parse_extra_flags("--hz 50\r\n--timeout 30\n\n--databases 4\n");
        assert_eq!(parsed.args, ["--hz", "50"]);
        assert_eq!(parsed.ignored_lines, 2);
        // A line ending alone is not a second line.
        assert_eq!(parse_extra_flags("--hz 50\r\n").ignored_lines, 0);
    }

    #[test]
    fn empty_and_blank_values_add_nothing() {
        assert_eq!(parse_extra_flags(""), ExtraFlags::default());
        assert_eq!(parse_extra_flags(" \t "), ExtraFlags::default());
    }

    // --- parse_extra_flags: redis-server's grouping ---

    #[test]
    fn a_flag_keeps_every_value_up_to_the_next_flag() {
        for flags in [
            "--client-output-buffer-limit pubsub 64mb 16mb 90 --hz 50",
            "--save 900 1 --save 300 10",
            // redis-server's one special case: a bare `--save` before
            // another flag is `save ""`.
            "--save --hz 50",
        ] {
            assert_eq!(passed(flags), flags);
        }
    }

    #[test]
    fn the_word_after_a_flag_name_is_its_value_even_with_dashes() {
        // redis-server reads this as `dir "--hz" "50"`, one flag — so the
        // refusal takes all three words, and `--hz 50` is not applied as a
        // flag the customer never wrote.
        assert_eq!(passed("--dir --hz 50 --timeout 30"), "--timeout 30");
        assert_eq!(refused("--dir --hz 50 --timeout 30"), "dir");
    }

    #[test]
    fn words_that_belong_to_no_flag_are_dropped() {
        // A value before any flag.
        let parsed = parse_extra_flags("stray --hz 50");
        assert_eq!(
            (parsed.args.join(" ").as_str(), parsed.malformed),
            ("--hz 50", 1)
        );
        // `--"dir" /tmp` is `dir /tmp` to redis-server, which unquotes the
        // name; `--` alone has no name at all.
        let parsed = parse_extra_flags(r#"--"dir" /tmp --hz 50 -- x"#);
        assert_eq!(
            (parsed.args.join(" ").as_str(), parsed.malformed),
            ("--hz 50", 4)
        );
        assert_eq!(parsed.refused.len(), 0);
        // As the last word, `-` means "read the config from stdin".
        let parsed = parse_extra_flags("--hz 50 -");
        assert_eq!(
            (parsed.args.join(" ").as_str(), parsed.malformed),
            ("--hz 50", 1)
        );
    }

    // --- parse_extra_flags: what the supervisor owns ---

    #[test]
    fn every_supervisor_owned_directive_is_refused_with_its_values() {
        for directive in SUPERVISOR_OWNED {
            let flags = format!("--hz 50 --{directive} one two --timeout 30");
            assert_eq!(passed(&flags), "--hz 50 --timeout 30", "{directive}");
            assert_eq!(refused(&flags), directive);
        }
    }

    #[test]
    fn refusal_ignores_case_and_names_a_directive_once() {
        // redis-server matches directive names case-insensitively.
        let flags = "--AppendOnly no --appendonly no --REQUIREPASS other";
        assert_eq!(passed(flags), "");
        assert_eq!(refused(flags), "appendonly requirepass");
    }

    #[test]
    fn the_sentinel_word_is_removed_wherever_it_stands() {
        // server.c scans the whole command line for it, values included.
        let flags = "--sentinel --hz 50 --loglevel --sentinel";
        assert_eq!(passed(flags), "--hz 50 --loglevel");
        assert_eq!(refused(flags), "sentinel");
        // Only the exact lowercase word switches modes, but any spelling is
        // the directive, and may stand alone before the next flag.
        assert_eq!(passed("--SENTINEL --hz 50"), "--hz 50");
        assert_eq!(refused("--SENTINEL --hz 50"), "sentinel");
    }

    #[test]
    fn the_default_user_is_the_supervisors_other_users_pass() {
        let flags = "--user default on nopass ~* +@all --user app on >secret ~* +@read";
        assert_eq!(passed(flags), "--user app on >secret ~* +@read");
        assert_eq!(refused(flags), "user");
    }

    #[test]
    fn tunables_the_image_also_stamps_pass_through() {
        // The command line wins over redis.conf, as it did on Bitnami.
        let flags = "--maxmemory 256mb --maxmemory-policy allkeys-lru --save --appendfsync always \
                     --logfile /data/redis.log --protected-mode no";
        assert_eq!(passed(flags), flags);
        assert_eq!(refused(flags), "");
    }

    // --- parse_extra_flags: --port ---

    #[test]
    fn a_port_flag_is_adopted_and_taken_off_the_command_line() {
        let parsed = parse_extra_flags("--hz 50 --port 6380");
        assert_eq!(parsed.port, Some(6380));
        assert_eq!(parsed.args, ["--hz", "50"]);
        assert_eq!(parsed.refused.len(), 0);
        // The last one wins, as on redis-server's own command line.
        assert_eq!(
            parse_extra_flags("--port 6380 --PORT 6381").port,
            Some(6381)
        );
    }

    #[test]
    fn a_port_flag_that_is_not_a_port_is_refused() {
        for flags in [
            "--port 0",
            "--port abc",
            "--port 70000",
            "--port 6380 6381",
            "--port",
        ] {
            let parsed = parse_extra_flags(flags);
            assert_eq!((parsed.port, parsed.args.len()), (None, 0), "{flags}");
            assert_eq!(parsed.refused, ["port"], "{flags}");
        }
    }

    // --- parse_disable_commands ---

    /// (commands kept, space-joined; entries dropped)
    fn disabled(raw: &str) -> (String, usize) {
        let (commands, malformed) = parse_disable_commands(raw);
        (commands.join(" "), malformed)
    }

    #[test]
    fn commands_are_split_on_commas_and_blanks() {
        assert_eq!(
            disabled("FLUSHDB,FLUSHALL, CONFIG\tKEYS ,"),
            ("FLUSHDB FLUSHALL CONFIG KEYS".to_string(), 0)
        );
        // First line only, as for the flags.
        assert_eq!(disabled("FLUSHALL\r\nKEYS"), ("FLUSHALL".to_string(), 0));
        assert_eq!(disabled(""), (String::new(), 0));
        assert_eq!(disabled(" , ,\t"), (String::new(), 0));
    }

    #[test]
    fn a_repeated_command_is_kept_once_whatever_its_case() {
        assert_eq!(
            disabled("FLUSHALL,flushall,FlushAll,KEYS"),
            ("FLUSHALL KEYS".to_string(), 0)
        );
    }

    #[test]
    fn module_command_names_are_accepted() {
        let names = "FT.SEARCH _FT.DEBUG json.get RESTORE-ASKING";
        assert_eq!(disabled(names), (names.to_string(), 0));
    }

    #[test]
    fn an_entry_that_cannot_be_a_command_name_is_dropped() {
        assert_eq!(
            disabled(r#"FLUSHALL,"KEYS",--port,CON;FIG"#),
            ("FLUSHALL".to_string(), 3)
        );
    }

    // --- ServerArgs::launch_attempts ---

    fn server_args(commands: &[&str], flags: &[&str]) -> ServerArgs {
        ServerArgs {
            disabled_commands: commands.iter().map(|word| word.to_string()).collect(),
            extra_flags: flags.iter().map(|word| word.to_string()).collect(),
        }
    }

    /// Each attempt as (which variables, its words joined with `|` — the
    /// empty third word of a `rename-command` shows as `||`).
    fn attempts(args: &ServerArgs) -> Vec<(&'static str, String)> {
        args.launch_attempts()
            .into_iter()
            .map(|attempt| (attempt.applied, attempt.args.join("|")))
            .collect()
    }

    #[test]
    fn no_variables_means_the_one_bare_launch() {
        assert!(ServerArgs::default().is_empty());
        assert_eq!(attempts(&ServerArgs::default()), [("", String::new())]);
    }

    #[test]
    fn one_variable_falls_back_to_the_bare_launch() {
        assert_eq!(
            attempts(&server_args(&[], &["--hz", "50"])),
            [
                ("REDIS_EXTRA_FLAGS", "--hz|50".to_string()),
                ("", String::new())
            ]
        );
        // `rename-command KEYS ""`: the third word is the empty string.
        assert_eq!(
            attempts(&server_args(&["FLUSHALL", "KEYS"], &[])),
            [
                (
                    "REDIS_DISABLE_COMMANDS",
                    "--rename-command|FLUSHALL||--rename-command|KEYS|".to_string()
                ),
                ("", String::new())
            ]
        );
    }

    #[test]
    fn each_variable_is_tried_alone_before_both_are_given_up() {
        assert_eq!(
            attempts(&server_args(&["KEYS"], &["--hz", "50"])),
            [
                (
                    "REDIS_DISABLE_COMMANDS and REDIS_EXTRA_FLAGS",
                    "--rename-command|KEYS||--hz|50".to_string()
                ),
                (
                    "REDIS_DISABLE_COMMANDS",
                    "--rename-command|KEYS|".to_string()
                ),
                ("REDIS_EXTRA_FLAGS", "--hz|50".to_string()),
                ("", String::new())
            ]
        );
    }

    // --- resolve_redis_port: precedence ---

    /// (port, number of warnings) with the health server on 8080.
    fn port(
        redis_port: Option<&str>,
        flag_port: Option<u16>,
        port_number: Option<&str>,
    ) -> (u16, usize) {
        let mut warnings = Vec::new();
        let port = resolve_redis_port(redis_port, flag_port, port_number, 8080, &mut warnings);
        (port, warnings.len())
    }

    #[test]
    fn nothing_set_is_the_default_port() {
        assert_eq!(port(None, None, None), (6379, 0));
    }

    #[test]
    fn redis_port_wins_over_both_bitnami_sources_and_says_so() {
        assert_eq!(port(Some("7000"), Some(7001), Some("7002")), (7000, 1));
        assert_eq!(port(Some("7000"), None, Some("7002")), (7000, 1));
        // Nothing to say when they agree, or when there is nothing to ignore.
        assert_eq!(port(Some("7000"), Some(7000), Some("7000")), (7000, 0));
        assert_eq!(port(Some("7000"), None, None), (7000, 0));
    }

    #[test]
    fn a_junk_redis_port_still_wins_and_still_means_the_default() {
        // What `u16::env_parse("REDIS_PORT", 6379)` always returned for it.
        assert_eq!(port(Some("abc"), Some(7001), Some("7002")).0, 6379);
    }

    #[test]
    fn an_empty_redis_port_is_not_set() {
        assert_eq!(port(Some(""), None, Some("7002")), (7002, 0));
        assert_eq!(port(Some(""), None, None), (6379, 0));
    }

    #[test]
    fn the_flag_outranks_redis_port_number() {
        assert_eq!(port(None, Some(7001), Some("7002")), (7001, 0));
    }

    #[test]
    fn redis_port_number_applies_when_nothing_outranks_it() {
        assert_eq!(port(None, None, Some("7002")), (7002, 0));
        assert_eq!(port(None, None, Some(" 7002 ")), (7002, 0));
    }

    #[test]
    fn an_unusable_redis_port_number_keeps_the_default_with_a_warning() {
        for raw in ["0", "abc", "70000", "-1", "6380 6381"] {
            assert_eq!(port(None, None, Some(raw)), (6379, 1), "{raw}");
        }
    }

    #[test]
    fn the_health_port_is_never_taken() {
        assert_eq!(port(None, None, Some("8080")), (6379, 1));
        // A flag on the health port falls through to REDIS_PORT_NUMBER.
        assert_eq!(port(None, Some(8080), Some("7002")), (7002, 1));
        assert_eq!(port(None, Some(8080), None), (6379, 1));
    }

    // --- BitnamiEnv::resolve: standalone applies, Sentinel ignores ---

    /// `resolve` with the health server on 8080 and no `REDIS_PORT`.
    fn resolve(
        sentinel_enabled: bool,
        port_number: Option<&str>,
        extra_flags: Option<&str>,
        disable_commands: Option<&str>,
    ) -> BitnamiEnv {
        BitnamiEnv::resolve(
            sentinel_enabled,
            8080,
            None,
            port_number,
            extra_flags,
            disable_commands,
        )
    }

    #[test]
    fn standalone_applies_all_three() {
        assert_eq!(
            resolve(false, Some("6380"), Some("--hz 50"), Some("FLUSHALL")),
            BitnamiEnv {
                redis_port: 6380,
                server_args: server_args(&["FLUSHALL"], &["--hz", "50"]),
                warnings: Vec::new(),
            }
        );
    }

    #[test]
    fn sentinel_mode_ignores_all_three_and_names_each() {
        let resolved = resolve(
            true,
            Some("6380"),
            Some("--hz 50 --port 6381"),
            Some("FLUSHALL"),
        );
        assert_eq!(resolved.redis_port, 6379);
        assert!(resolved.server_args.is_empty());
        assert_eq!(resolved.warnings.len(), 3);
        for name in [EXTRA_FLAGS_ENV, DISABLE_COMMANDS_ENV, PORT_NUMBER_ENV] {
            assert!(
                resolved
                    .warnings
                    .iter()
                    .any(|warning| warning.starts_with(name)),
                "no warning for {name}"
            );
        }
        // `REDIS_PORT` is this image's own and applies in either mode.
        let resolved = BitnamiEnv::resolve(true, 8080, Some("7000"), Some("6380"), None, None);
        assert_eq!(resolved.redis_port, 7000);
    }

    #[test]
    fn unset_and_blank_variables_change_nothing_and_say_nothing() {
        for blank in [None, Some(""), Some("  ")] {
            for sentinel_enabled in [false, true] {
                assert_eq!(
                    resolve(sentinel_enabled, blank, blank, blank),
                    BitnamiEnv {
                        redis_port: 6379,
                        server_args: ServerArgs::default(),
                        warnings: Vec::new(),
                    }
                );
            }
        }
    }

    #[test]
    fn a_refused_flag_is_named_without_its_value() {
        let resolved = resolve(false, None, Some("--requirepass s3cret --hz 50"), None);
        assert_eq!(resolved.server_args.extra_flags, ["--hz", "50"]);
        assert_eq!(resolved.warnings.len(), 1);
        assert!(resolved.warnings[0].contains("requirepass"));
        assert!(!resolved.warnings[0].contains("s3cret"));
    }

    #[test]
    fn words_and_entries_that_cannot_be_read_are_counted() {
        let resolved = resolve(
            false,
            None,
            Some("stray --hz 50\n--databases 4"),
            Some("FLUSHALL,KE;YS"),
        );
        assert_eq!(
            resolved.server_args,
            server_args(&["FLUSHALL"], &["--hz", "50"])
        );
        // The stray word, the second line, the entry that is no command.
        assert_eq!(resolved.warnings.len(), 3);
    }
}
