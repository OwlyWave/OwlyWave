// Copyright 2026 RisingWave Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A budget of retained WAL for the Postgres sinks that write into one database.
//!
//! A replication slot keeps the WAL of its server on disk from its `restart_lsn` on. When the
//! database that Postgres sinks write into is also read by a logical replication slot (the CDC
//! source of RisingWave, for instance), the WAL that the sinks produce stays on disk until the
//! slot confirms it, and a fast sink can fill the WAL volume.
//!
//! The limit comes from the target server: Postgres invalidates a slot (`wal_status = lost`) whose
//! retained WAL exceeds `max_slot_wal_keep_size`. Every decoupled Postgres sink holds its writes
//! while the WAL retained by a replication slot of a Postgres CDC source of RisingWave on the
//! target database is above 95 % of this setting, read from `pg_settings` at every poll (a
//! change by a reload of the configuration applies at the next poll), and writes again once it is
//! back under the resume size (default 80 % of the threshold, `wal_retention.resume_bytes` to
//! change it). When
//! the setting is `-1` (unlimited) or does not exist (Postgres before 13), no slot can be
//! invalidated and the sinks are not held. `wal_retention.max_bytes` gives a stricter threshold
//! (the smaller one applies, it applies alone when the setting is unlimited), and `off` or `0`
//! disables the hold of a sink. The other slots of the server (other consumers) are ignored. One
//! monitor per target database (host, port and database) and per process polls the retained size
//! on its own connection and shares the state with every sink writing into that database: the
//! smallest values given by these sinks apply.
//!
//! The slots of the CDC sources come from the catalog: the meta node sends the slots of all the
//! Postgres CDC sources to every compute node, at its subscription and after each change of the
//! sources (see [`set_cdc_slots`]). A sink therefore counts the slot of a source whose actors run
//! on another compute node, or do not run at all (paused, failing). A slot counts for a target when its upstream is the same database of
//! the same server as the target: the servers are compared by the `system_identifier` that they
//! report, and the databases by name, so that two spellings of one host (an alias, an address)
//! match and two servers behind one address do not. Without a CDC slot of RisingWave on the
//! target, the budget never holds.
//!
//! A held sink stops reading its log store, which grows in the storage of RisingWave: the rest of
//! the streaming graph keeps checkpointing. This is why the option requires a decoupled sink
//! (checked by the frontend when the sink is created).
//!
//! When the retained size can not be read (missing privilege, connection failure), the monitor
//! logs a warning, counts the failure and lets the sinks write (fail open).

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Weak};
use std::time::{Duration, Instant};

use anyhow::{Context, anyhow, bail};
use parking_lot::Mutex;
use risingwave_common::metrics::{
    LabelGuardedIntCounter, LabelGuardedIntCounterVec, LabelGuardedIntGauge,
    LabelGuardedIntGaugeVec,
};
use risingwave_common::monitor::GLOBAL_METRICS_REGISTRY;
use risingwave_common::secret::LocalSecretManager;
use risingwave_common::{
    register_guarded_int_counter_vec_with_registry, register_guarded_int_gauge_vec_with_registry,
};
use risingwave_pb::meta::cdc_slots::PbCdcSlot;
use risingwave_pb::secret::PbSecretRef;
use thiserror_ext::AsReport;
use tokio::sync::watch;

use crate::connector_common::{PgConnectionConfig, TcpKeepaliveConfig, create_pg_client};
use crate::sink::SinkLogReader;
use crate::sink::log_store::{LogStoreReadItem, LogStoreResult};
use crate::source::UPSTREAM_SOURCE_KEY;
use crate::source::cdc::POSTGRES_CDC_CONNECTOR;

/// A threshold of retained WAL stricter than the one given by the server (none by default);
/// `off` or `0` disables the hold of the sink.
pub const MAX_BYTES_OPTION: &str = "wal_retention.max_bytes";
/// The value of [`MAX_BYTES_OPTION`] that disables the hold (`0` does too).
pub const OFF: &str = "off";
/// The size of retained WAL under which held sinks write again (default: 80 % of the threshold).
pub const RESUME_BYTES_OPTION: &str = "wal_retention.resume_bytes";
/// How often the retained size is read (default: 5 seconds).
pub const POLL_INTERVAL_OPTION: &str = "wal_retention.poll_interval";

/// The share of `max_slot_wal_keep_size` above which the sinks hold their writes.
const SLOT_KEEP_SIZE_PERCENT: u128 = 95;
const DEFAULT_RESUME_PERCENT: u128 = 80;
/// Bound of a connection or of a read of the retained WAL: a monitor never waits forever.
const READ_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(5);
const MIN_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// The WAL retained by the slot that retains the most among the slots named by `$1` in the
/// current database, with what Postgres says about its reservation. `restart_lsn` is what keeps
/// the WAL on disk. `max_slot_wal_keep_size` limits each slot alone: the slot that retains the
/// most is the one to compare with it.
const RETAINED_WAL_SQL: &str = "\
    SELECT slot_name::text, \
           pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint, \
           wal_status, \
           safe_wal_size \
    FROM pg_replication_slots \
    WHERE restart_lsn IS NOT NULL \
      AND database = current_database() \
      AND slot_name::text = ANY($1) \
    ORDER BY 2 DESC \
    LIMIT 1";

/// The limit of WAL retained by a slot (Postgres 13 and later), in its unit. Readable by any role.
const SLOT_KEEP_SIZE_SQL: &str =
    "SELECT setting, unit FROM pg_settings WHERE name = 'max_slot_wal_keep_size'";

/// The identity of the database of a connection, as the server reports it.
const IDENTITY_SQL: &str =
    "SELECT system_identifier, current_database()::text FROM pg_control_system()";

/// How long a CDC upstream whose identity could not be read waits before the next attempt.
const IDENTITY_RETRY: Duration = Duration::from_secs(60);

/// The options of one sink. The threshold itself depends on the target server, see
/// [`WalRetentionSettings::thresholds`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalRetentionSettings {
    /// `wal_retention.max_bytes`: a threshold stricter than the one of the server.
    pub max_bytes: Option<u64>,
    /// `wal_retention.resume_bytes`.
    pub resume_bytes: Option<u64>,
    pub poll_interval: Duration,
}

/// The sizes of retained WAL in force for the sinks of a target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Thresholds {
    /// The sinks hold above this size.
    pub max_bytes: u64,
    /// Held sinks write again at or under this size.
    pub resume_bytes: u64,
}

impl Thresholds {
    /// Whether the sinks hold their writes after reading `retained` bytes, `held` being the
    /// current state: they hold above the maximum and write again at or under the resume size.
    pub fn next_held(&self, held: bool, retained: u64) -> bool {
        if held {
            retained > self.resume_bytes
        } else {
            retained > self.max_bytes
        }
    }
}

impl WalRetentionSettings {
    /// The options of a sink, `None` when `wal_retention.max_bytes` is `off` or `0` (the two
    /// other options are then checked and ignored).
    pub fn from_options(
        max_bytes: Option<&str>,
        resume_bytes: Option<&str>,
        poll_interval: Option<&str>,
    ) -> anyhow::Result<Option<Self>> {
        let max_bytes = max_bytes.map(parse_max_bytes).transpose()?;
        let disabled = max_bytes == Some(0);
        let resume_bytes = resume_bytes
            .map(|value| {
                parse_bytes(value)
                    .with_context(|| format!("failed to parse `{RESUME_BYTES_OPTION}`"))
            })
            .transpose()?;
        if let (Some(max_bytes), Some(resume_bytes)) = (max_bytes, resume_bytes)
            && resume_bytes > max_bytes
            && !disabled
        {
            bail!("`{RESUME_BYTES_OPTION}` must not be greater than `{MAX_BYTES_OPTION}`");
        }
        let poll_interval = match poll_interval {
            Some(value) => parse_duration(value)
                .with_context(|| format!("failed to parse `{POLL_INTERVAL_OPTION}`"))?,
            None => DEFAULT_POLL_INTERVAL,
        };
        if poll_interval < MIN_POLL_INTERVAL {
            bail!(
                "`{POLL_INTERVAL_OPTION}` must be at least {}ms",
                MIN_POLL_INTERVAL.as_millis()
            );
        }
        if disabled {
            return Ok(None);
        }
        Ok(Some(Self {
            max_bytes,
            resume_bytes,
            poll_interval,
        }))
    }

    /// The options shared by several sinks: the smallest value of each one.
    fn combine(settings: impl IntoIterator<Item = Self>) -> Option<Self> {
        settings.into_iter().reduce(|a, b| Self {
            max_bytes: min_some(a.max_bytes, b.max_bytes),
            resume_bytes: min_some(a.resume_bytes, b.resume_bytes),
            poll_interval: a.poll_interval.min(b.poll_interval),
        })
    }

    /// The thresholds in force given the limit of the server (`max_slot_wal_keep_size` in bytes,
    /// `None` when unlimited): the sinks hold above 95 % of this limit, or above
    /// `wal_retention.max_bytes` when it is smaller. `None` when neither applies: the sinks are
    /// not held. A limit of 0 lets Postgres invalidate any slot that falls behind by a WAL
    /// segment, whatever the sinks do: it gives no threshold either. The resume size is
    /// `wal_retention.resume_bytes` when it is at most the threshold, 80 % of the threshold
    /// otherwise.
    pub fn thresholds(&self, slot_keep_size: Option<u64>) -> Option<Thresholds> {
        let from_server = slot_keep_size
            .filter(|bytes| *bytes > 0)
            .map(|bytes| (bytes as u128 * SLOT_KEEP_SIZE_PERCENT / 100) as u64);
        let max_bytes = min_some(self.max_bytes, from_server)?;
        let resume_bytes = self
            .resume_bytes
            .filter(|resume| *resume <= max_bytes)
            .unwrap_or((max_bytes as u128 * DEFAULT_RESUME_PERCENT / 100) as u64);
        Some(Thresholds {
            max_bytes,
            resume_bytes,
        })
    }
}

/// The smaller of two optional values, a missing one meaning no bound.
fn min_some(a: Option<u64>, b: Option<u64>) -> Option<u64> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The value of `wal_retention.max_bytes`: a size, `0` or `off` to disable the hold.
fn parse_max_bytes(value: &str) -> anyhow::Result<u64> {
    if value.trim().eq_ignore_ascii_case(OFF) {
        return Ok(0);
    }
    parse_bytes(value).with_context(|| {
        format!("failed to parse `{MAX_BYTES_OPTION}` (a size, or `{OFF}` / `0` to disable)")
    })
}

/// Whether `wal_retention.max_bytes` is set to a threshold (not absent, not `off` or `0`): such a
/// threshold requires a decoupled sink, and is checked when the sink is created. An unreadable
/// value counts as set, so that its error is reported.
pub fn is_explicit_budget(max_bytes: Option<&str>) -> bool {
    max_bytes.is_some_and(|value| parse_max_bytes(value).map_or(true, |bytes| bytes > 0))
}

/// A size in bytes: an integer, optionally followed by a unit `B`, `kB`, `MB`, `GB` or `TB`
/// (multiples of 1024, as in the settings of Postgres; case ignored).
pub fn parse_bytes(value: &str) -> anyhow::Result<u64> {
    let value = value.trim();
    let digits = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    let (number, unit) = value.split_at(digits);
    let number: u64 = number
        .parse()
        .map_err(|_| anyhow!("`{value}` is not a size in bytes, e.g. `1073741824` or `1GB`"))?;
    let multiplier: u64 = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "kb" => 1 << 10,
        "mb" => 1 << 20,
        "gb" => 1 << 30,
        "tb" => 1 << 40,
        unit => bail!("unknown unit `{unit}` in `{value}`: use B, kB, MB, GB or TB"),
    };
    number
        .checked_mul(multiplier)
        .ok_or_else(|| anyhow!("`{value}` is too large"))
}

/// `max_slot_wal_keep_size` as the target server gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SlotKeepSize {
    /// The setting does not exist (Postgres before 13): slots retain WAL without limit.
    Absent,
    /// `-1`: slots retain WAL without limit.
    Unlimited,
    Bytes(u64),
}

impl SlotKeepSize {
    fn bytes(self) -> Option<u64> {
        match self {
            Self::Bytes(bytes) => Some(bytes),
            Self::Absent | Self::Unlimited => None,
        }
    }
}

/// The value of a memory setting of Postgres in bytes, from the `setting` and `unit` columns of
/// `pg_settings`; `None` for a negative value (`-1`: unlimited). The unit is `B`, `kB`, `MB`,
/// `GB` or `TB`, possibly preceded by a number (`8kB` for a setting counted in pages).
fn parse_setting_bytes(setting: &str, unit: Option<&str>) -> anyhow::Result<Option<u64>> {
    let value: i64 = setting
        .trim()
        .parse()
        .map_err(|_| anyhow!("`{setting}` is not an integer setting"))?;
    if value < 0 {
        return Ok(None);
    }
    let unit = unit.unwrap_or("").trim();
    let unit_bytes = if unit.starts_with(|c: char| c.is_ascii_digit()) {
        parse_bytes(unit)
    } else {
        parse_bytes(&format!("1{unit}"))
    }
    .with_context(|| format!("unknown unit `{unit}` of a setting"))?;
    (value as u64)
        .checked_mul(unit_bytes)
        .map(Some)
        .ok_or_else(|| anyhow!("setting `{setting}` `{unit}` is too large"))
}

/// Reads `max_slot_wal_keep_size` on the target server.
async fn read_slot_keep_size(client: &tokio_postgres::Client) -> anyhow::Result<SlotKeepSize> {
    let Some(row) = client.query_opt(SLOT_KEEP_SIZE_SQL, &[]).await? else {
        return Ok(SlotKeepSize::Absent);
    };
    let setting: String = row.try_get(0)?;
    let unit: Option<String> = row.try_get(1)?;
    Ok(
        match parse_setting_bytes(&setting, unit.as_deref())
            .context("failed to read `max_slot_wal_keep_size`")?
        {
            Some(bytes) => SlotKeepSize::Bytes(bytes),
            None => SlotKeepSize::Unlimited,
        },
    )
}

/// A duration: an integer followed by `ms`, `s`, `min` or `h`; an integer alone is seconds.
pub fn parse_duration(value: &str) -> anyhow::Result<Duration> {
    let value = value.trim();
    let digits = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    let (number, unit) = value.split_at(digits);
    let number: u64 = number
        .parse()
        .map_err(|_| anyhow!("`{value}` is not a duration, e.g. `5s` or `500ms`"))?;
    Ok(match unit.trim().to_ascii_lowercase().as_str() {
        "ms" => Duration::from_millis(number),
        "" | "s" => Duration::from_secs(number),
        "min" | "m" => Duration::from_secs(number.saturating_mul(60)),
        "h" => Duration::from_secs(number.saturating_mul(3600)),
        unit => bail!("unknown unit `{unit}` in `{value}`: use ms, s, min or h"),
    })
}

/// The database that a monitor watches. The retained WAL is a property of the server, but the
/// budget is per database, as the sinks are configured.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TargetKey {
    host: String,
    port: u16,
    database: String,
}

impl TargetKey {
    fn label(&self) -> String {
        format!("{}:{}/{}", self.host, self.port, self.database)
    }
}

struct Member {
    settings: WalRetentionSettings,
    connection: PgConnectionConfig,
    tcp_keepalive: Option<TcpKeepaliveConfig>,
}

/// The monitor of the retained WAL of one target database, shared by the sinks writing into it.
struct Monitor {
    key: TargetKey,
    members: Mutex<BTreeMap<u64, Member>>,
    next_member_id: AtomicU64,
    held: watch::Sender<bool>,
}

impl Monitor {
    fn settings(&self) -> Option<WalRetentionSettings> {
        WalRetentionSettings::combine(self.members.lock().values().map(|member| member.settings))
    }

    /// The connection settings of the oldest sink still registered: the monitor connects with
    /// the credentials of a sink.
    fn connection(&self) -> Option<(PgConnectionConfig, Option<TcpKeepaliveConfig>)> {
        self.members
            .lock()
            .values()
            .next()
            .map(|member| (member.connection.clone(), member.tcp_keepalive.clone()))
    }
}

static MONITORS: LazyLock<Mutex<HashMap<TargetKey, Weak<Monitor>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// The registration of a sink with the monitor of its target database. The sink waits for
/// [`WalRetentionMember::wait_writable`] before it reads its log store, or reads it with
/// [`WalRetentionMember::next_item`]. Dropping the member
/// removes its settings; the monitor stops with its last member.
pub struct WalRetentionMember {
    monitor: Arc<Monitor>,
    id: u64,
    held: watch::Receiver<bool>,
}

impl std::fmt::Debug for WalRetentionMember {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WalRetentionMember")
            .field("target", &self.monitor.key)
            .field("id", &self.id)
            .finish()
    }
}

impl WalRetentionMember {
    /// Registers a sink writing into the database of `connection`, starting the monitor of this
    /// database if it is not running in this process.
    pub fn join(
        settings: WalRetentionSettings,
        connection: PgConnectionConfig,
        tcp_keepalive: Option<TcpKeepaliveConfig>,
    ) -> Self {
        let key = TargetKey {
            host: connection.host.clone(),
            port: connection.port,
            database: connection.database.clone(),
        };
        let mut monitors = MONITORS.lock();
        monitors.retain(|_, monitor| monitor.strong_count() > 0);
        let (monitor, started) = match monitors.get(&key).and_then(Weak::upgrade) {
            Some(monitor) => (monitor, false),
            None => {
                let monitor = Arc::new(Monitor {
                    key: key.clone(),
                    members: Mutex::new(BTreeMap::new()),
                    next_member_id: AtomicU64::new(0),
                    held: watch::Sender::new(false),
                });
                monitors.insert(key, Arc::downgrade(&monitor));
                (monitor, true)
            }
        };
        drop(monitors);
        let id = monitor.next_member_id.fetch_add(1, Ordering::Relaxed);
        monitor.members.lock().insert(
            id,
            Member {
                settings,
                connection,
                tcp_keepalive,
            },
        );
        if started {
            tokio::spawn(poll_loop(Arc::downgrade(&monitor)));
        }
        let held = monitor.held.subscribe();
        Self { monitor, id, held }
    }

    /// Returns once the sinks of the target database may write.
    pub async fn wait_writable(&mut self) {
        if !*self.held.borrow() {
            return;
        }
        // The sender lives as long as the monitor, which this member keeps alive.
        let _ = self.held.wait_for(|held| !*held).await;
    }

    /// Reads the next item of the log store of a sink once the sinks may write. The sink is
    /// usually waiting for its next item when a hold starts: a chunk received then waits for
    /// the end of the hold before it is handed to the sink, otherwise the sink would write it
    /// while held. Barriers are handed over at once: they write nothing.
    pub async fn next_item<R: SinkLogReader>(
        &mut self,
        log_reader: &mut R,
    ) -> LogStoreResult<(u64, LogStoreReadItem)> {
        self.wait_writable().await;
        let (epoch, item) = log_reader.next_item().await?;
        if matches!(item, LogStoreReadItem::StreamChunk { .. }) {
            self.wait_writable().await;
        }
        Ok((epoch, item))
    }

    #[cfg(test)]
    fn is_held(&self) -> bool {
        *self.held.borrow()
    }
}

impl Drop for WalRetentionMember {
    fn drop(&mut self) {
        self.monitor.members.lock().remove(&self.id);
    }
}

/// A database as its server identifies it: the identifier of the cluster (`pg_control_system`)
/// and the name of the database.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DatabaseIdentity {
    system_identifier: i64,
    database: String,
}

async fn read_identity(client: &tokio_postgres::Client) -> anyhow::Result<DatabaseIdentity> {
    let row = client.query_one(IDENTITY_SQL, &[]).await?;
    Ok(DatabaseIdentity {
        system_identifier: row.try_get(0)?,
        database: row.try_get(1)?,
    })
}

/// The replication slot of a Postgres CDC source of RisingWave, as its properties give it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CdcSlotKey {
    host: String,
    port: u16,
    database: String,
    slot_name: String,
}

/// The properties of a Postgres CDC source that name its slot and connect to its upstream
/// database: the meta node sends only these to the compute nodes (see [`cdc_slot_of_source`]).
pub const CDC_SLOT_PROPERTIES: [&str; 8] = [
    "hostname",
    "port",
    "database.name",
    "slot.name",
    "username",
    "password",
    "ssl.mode",
    "ssl.root.cert",
];

/// The slot of a source as the meta node sends it to the compute nodes, from the properties of
/// the source in the catalog: `None` when the source is not a Postgres CDC source. Only the
/// properties of [`CDC_SLOT_PROPERTIES`] are kept, with their secrets as references: a compute
/// node resolves them with its own copy of the secrets.
pub fn cdc_slot_of_source(
    source_id: u32,
    properties: &BTreeMap<String, String>,
    secret_refs: &BTreeMap<String, PbSecretRef>,
) -> Option<PbCdcSlot> {
    let connector = properties.get(UPSTREAM_SOURCE_KEY)?;
    if !connector.eq_ignore_ascii_case(POSTGRES_CDC_CONNECTOR) {
        return None;
    }
    let keep = |key: &String| CDC_SLOT_PROPERTIES.contains(&key.as_str());
    Some(PbCdcSlot {
        source_id,
        properties: properties
            .iter()
            .filter(|(key, _)| keep(key))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        secret_refs: secret_refs
            .iter()
            .filter(|(key, _)| keep(key))
            .map(|(key, value)| (key.clone(), *value))
            .collect(),
    })
}

struct CdcSlot {
    /// The properties of the source that connect to its upstream, secrets not resolved: they
    /// are resolved at each connection, so that a secret changed since applies.
    properties: BTreeMap<String, String>,
    secret_refs: BTreeMap<String, PbSecretRef>,
    /// The identity of the upstream database, once read.
    identity: Option<DatabaseIdentity>,
    /// The last failed attempt to read the identity.
    failed_at: Option<Instant>,
}

impl CdcSlot {
    /// The connection to the upstream of the slot, with the secrets of the compute node.
    fn connection(&self) -> anyhow::Result<PgConnectionConfig> {
        let properties = resolve_secrets(&self.properties, &self.secret_refs)?;
        let get = |key: &str| properties.get(key).cloned();
        Ok(PgConnectionConfig {
            host: get("hostname").unwrap_or_default(),
            port: get("port")
                .and_then(|port| port.parse::<u16>().ok())
                .unwrap_or_default(),
            user: get("username").unwrap_or_default(),
            password: get("password").unwrap_or_default(),
            database: get("database.name").unwrap_or_default(),
            ssl_mode: get("ssl.mode")
                .and_then(|mode| mode.parse().ok())
                .unwrap_or_default(),
            ssl_root_cert: get("ssl.root.cert"),
        })
    }
}

fn resolve_secrets(
    properties: &BTreeMap<String, String>,
    secret_refs: &BTreeMap<String, PbSecretRef>,
) -> anyhow::Result<BTreeMap<String, String>> {
    if secret_refs.is_empty() {
        return Ok(properties.clone());
    }
    Ok(LocalSecretManager::global().fill_secrets(properties.clone(), secret_refs.clone())?)
}

/// The slots of the Postgres CDC sources of the cluster, by slot, with the identity of their
/// upstream once read.
#[derive(Default)]
struct CdcSlotRegistry {
    slots: HashMap<CdcSlotKey, CdcSlot>,
}

impl CdcSlotRegistry {
    /// Replaces the slots with those of `slots`, the whole list of the catalog. The identity of
    /// the upstream of a slot that stays is kept; its properties are those of the new list.
    fn replace(&mut self, slots: &[PbCdcSlot]) {
        let mut next = HashMap::with_capacity(slots.len());
        for slot in slots {
            let properties: BTreeMap<String, String> =
                slot.properties.clone().into_iter().collect();
            let secret_refs: BTreeMap<String, PbSecretRef> =
                slot.secret_refs.clone().into_iter().collect();
            let key = match resolve_secrets(&properties, &secret_refs)
                .map(|properties| cdc_slot_key(&properties))
            {
                Ok(Some(key)) => key,
                Ok(None) => {
                    tracing::warn!(
                        source_id = slot.source_id,
                        "a postgres CDC source without host, port, database or slot name: it does \
                         not count for the WAL budget of the sinks"
                    );
                    continue;
                }
                Err(e) => {
                    tracing::warn!(
                        source_id = slot.source_id,
                        error = %e.as_report(),
                        "can not resolve the secrets of a postgres CDC source: it does not count \
                         for the WAL budget of the sinks"
                    );
                    continue;
                }
            };
            let (identity, failed_at) = match self.slots.remove(&key) {
                Some(previous) => (previous.identity, previous.failed_at),
                None => {
                    tracing::info!(
                        source_id = slot.source_id,
                        slot = %key.slot_name,
                        database = %key.database,
                        "postgres CDC slot registered for the WAL budget of sinks"
                    );
                    (None, None)
                }
            };
            next.insert(
                key,
                CdcSlot {
                    properties,
                    secret_refs,
                    identity,
                    failed_at,
                },
            );
        }
        for key in self.slots.keys() {
            if !next.contains_key(key) {
                tracing::info!(
                    slot = %key.slot_name,
                    database = %key.database,
                    "postgres CDC slot removed from the WAL budget of sinks"
                );
            }
        }
        self.slots = next;
    }

    fn has_slot_in_database(&self, database: &str) -> bool {
        self.slots.keys().any(|key| key.database == database)
    }
}

/// The slot named by the properties of a Postgres CDC source (`hostname`, `port`,
/// `database.name`, `slot.name`).
fn cdc_slot_key(properties: &BTreeMap<String, String>) -> Option<CdcSlotKey> {
    let get = |key: &str| properties.get(key).cloned();
    Some(CdcSlotKey {
        host: get("hostname")?,
        port: get("port")?.parse::<u16>().ok()?,
        database: get("database.name")?,
        slot_name: get("slot.name")?,
    })
}

/// The slots of the Postgres CDC sources of the catalog, as the meta node sends them (see
/// [`set_cdc_slots`]). A source counts whether its actors run or not, and wherever they run: a
/// paused or failing source is the one whose slot retains the most. A slot dropped with its
/// source is no longer in `pg_replication_slots` and would count for nothing anyway.
static CDC_SLOTS: LazyLock<Mutex<CdcSlotRegistry>> =
    LazyLock::new(|| Mutex::new(CdcSlotRegistry::default()));

/// Sets the slots of the Postgres CDC sources of the cluster: the whole list, which the meta node
/// sends to every compute node at its subscription and after each change of the sources.
pub fn set_cdc_slots(slots: &[PbCdcSlot]) {
    CDC_SLOTS.lock().replace(slots);
}

/// Whether a CDC slot of RisingWave has an upstream database of this name, on any server: the
/// condition for a slot to count for a target with this database.
fn has_cdc_slot_in_database(database: &str) -> bool {
    CDC_SLOTS.lock().has_slot_in_database(database)
}

/// Which of the CDC slots count for a target: those whose upstream is the database of the target.
/// When the identity of an upstream is unknown (it could not be read), its host, port and database
/// must be those of the target connection.
fn select_slots<'a>(
    target: &DatabaseIdentity,
    target_host: &str,
    target_port: u16,
    slots: impl IntoIterator<Item = (&'a CdcSlotKey, Option<&'a DatabaseIdentity>)>,
) -> Vec<String> {
    let mut names: Vec<String> = slots
        .into_iter()
        .filter(|(key, identity)| match identity {
            Some(identity) => identity == &target,
            None => {
                key.database == target.database
                    && key.port == target_port
                    && key.host.eq_ignore_ascii_case(target_host)
            }
        })
        .map(|(key, _)| key.slot_name.clone())
        .collect();
    names.sort();
    names.dedup();
    names
}

/// The names of the CDC slots of RisingWave on the target database, reading the identity of the
/// upstreams not known yet (on a connection with the credentials of their source).
async fn cdc_slots_on_target(
    target: &DatabaseIdentity,
    connection: &PgConnectionConfig,
) -> Vec<String> {
    let to_identify: Vec<(CdcSlotKey, anyhow::Result<PgConnectionConfig>)> = CDC_SLOTS
        .lock()
        .slots
        .iter()
        .filter(|(key, slot)| {
            key.database == target.database
                && slot.identity.is_none()
                && slot
                    .failed_at
                    .is_none_or(|failed_at| failed_at.elapsed() >= IDENTITY_RETRY)
        })
        .map(|(key, slot)| (key.clone(), slot.connection()))
        .collect();
    for (key, upstream) in to_identify {
        let result = async {
            let client = create_pg_client(&upstream?, None).await?;
            read_identity(&client).await
        };
        let result = tokio::time::timeout(READ_TIMEOUT, result)
            .await
            .unwrap_or_else(|_| Err(anyhow!("timed out")));
        let mut slots = CDC_SLOTS.lock();
        let Some(slot) = slots.slots.get_mut(&key) else {
            continue;
        };
        match result {
            Ok(identity) => {
                slot.identity = Some(identity);
                slot.failed_at = None;
            }
            Err(e) => {
                if slot.failed_at.is_none() {
                    tracing::warn!(
                        slot = %key.slot_name,
                        host = %key.host,
                        error = %e.as_report(),
                        "can not read the identity of the upstream of a postgres CDC source: its \
                         slot counts for the WAL budget of the sinks with the same host, port and \
                         database"
                    );
                }
                slot.failed_at = Some(Instant::now());
            }
        }
    }
    let slots = CDC_SLOTS.lock();
    select_slots(
        target,
        &connection.host,
        connection.port,
        slots
            .slots
            .iter()
            .map(|(key, slot)| (key, slot.identity.as_ref())),
    )
}

/// Runs the queries of the monitor once, at the creation of a sink: a sink that asks for a
/// budget it can not measure is refused rather than never held.
pub async fn check_measurable(
    connection: &PgConnectionConfig,
    tcp_keepalive: Option<TcpKeepaliveConfig>,
) -> anyhow::Result<()> {
    let client = create_pg_client(connection, tcp_keepalive).await?;
    async {
        read_identity(&client).await?;
        read_slot_keep_size(&client).await?;
        read_retained(&client, &[]).await
    }
    .await
    .with_context(|| {
        format!(
            "`{MAX_BYTES_OPTION}` needs to read the WAL retained by the replication slots and \
             their limit (`pg_replication_slots`, `pg_current_wal_lsn()`, \
             `pg_control_system()`, `max_slot_wal_keep_size` in `pg_settings`): grant \
             `pg_monitor` to the user of the sink"
        )
    })?;
    Ok(())
}

/// What one read of the retained WAL returned.
#[derive(Debug, Default)]
struct Reading {
    retained_bytes: u64,
    slot_name: Option<String>,
    wal_status: Option<String>,
    safe_wal_size: Option<i64>,
}

async fn read_retained(
    client: &tokio_postgres::Client,
    slot_names: &[String],
) -> anyhow::Result<Reading> {
    let Some(row) = client.query_opt(RETAINED_WAL_SQL, &[&slot_names]).await? else {
        return Ok(Reading::default());
    };
    let retained: Option<i64> = row.try_get(1)?;
    Ok(Reading {
        retained_bytes: retained.unwrap_or(0).max(0) as u64,
        slot_name: row.try_get(0)?,
        wal_status: row.try_get(2)?,
        safe_wal_size: row.try_get(3)?,
    })
}

struct MonitorMetrics {
    retained_bytes: LabelGuardedIntGauge,
    max_bytes: LabelGuardedIntGauge,
    slot_keep_size: LabelGuardedIntGauge,
    held: LabelGuardedIntGauge,
    held_ms: LabelGuardedIntCounter,
    poll_failures: LabelGuardedIntCounter,
    slots: LabelGuardedIntGauge,
}

struct MetricVecs {
    retained_bytes: LabelGuardedIntGaugeVec,
    max_bytes: LabelGuardedIntGaugeVec,
    slot_keep_size: LabelGuardedIntGaugeVec,
    held: LabelGuardedIntGaugeVec,
    held_ms: LabelGuardedIntCounterVec,
    poll_failures: LabelGuardedIntCounterVec,
    slots: LabelGuardedIntGaugeVec,
}

static METRICS: LazyLock<MetricVecs> = LazyLock::new(|| {
    let registry = &GLOBAL_METRICS_REGISTRY;
    MetricVecs {
        retained_bytes: register_guarded_int_gauge_vec_with_registry!(
            "postgres_sink_wal_retained_bytes",
            "WAL retained by the slots of the Postgres CDC sources of RisingWave on the target of \
             Postgres sinks with a budget, at the last successful read",
            &["target"],
            registry
        )
        .unwrap(),
        max_bytes: register_guarded_int_gauge_vec_with_registry!(
            "postgres_sink_wal_retention_max_bytes",
            "Retained WAL above which the Postgres sinks of a target hold their writes: 95 % of \
             max_slot_wal_keep_size of the target server, or the smaller wal_retention.max_bytes; \
             0 when none applies (no slot of a CDC source of RisingWave, or an unlimited \
             max_slot_wal_keep_size without wal_retention.max_bytes)",
            &["target"],
            registry
        )
        .unwrap(),
        slot_keep_size: register_guarded_int_gauge_vec_with_registry!(
            "postgres_sink_wal_retention_slot_keep_size_bytes",
            "max_slot_wal_keep_size of the server of a target of Postgres sinks at the last \
             successful read, in bytes; -1 when unlimited or not supported (Postgres before 13)",
            &["target"],
            registry
        )
        .unwrap(),
        held: register_guarded_int_gauge_vec_with_registry!(
            "postgres_sink_wal_retention_held",
            "1 while the Postgres sinks of a target hold their writes because of retained WAL",
            &["target"],
            registry
        )
        .unwrap(),
        held_ms: register_guarded_int_counter_vec_with_registry!(
            "postgres_sink_wal_retention_held_milliseconds",
            "Time the Postgres sinks of a target have held their writes because of retained WAL",
            &["target"],
            registry
        )
        .unwrap(),
        poll_failures: register_guarded_int_counter_vec_with_registry!(
            "postgres_sink_wal_retention_poll_failures",
            "Failed reads of the retained WAL of a target (the sinks then write)",
            &["target"],
            registry
        )
        .unwrap(),
        slots: register_guarded_int_gauge_vec_with_registry!(
            "postgres_sink_wal_retention_slots",
            "Number of slots of Postgres CDC sources of RisingWave counted for the WAL budget of a target",
            &["target"],
            registry
        )
        .unwrap(),
    }
});

impl MonitorMetrics {
    fn new(key: &TargetKey) -> Self {
        let label = [key.label()];
        Self {
            retained_bytes: METRICS.retained_bytes.with_guarded_label_values(&label),
            max_bytes: METRICS.max_bytes.with_guarded_label_values(&label),
            slot_keep_size: METRICS.slot_keep_size.with_guarded_label_values(&label),
            held: METRICS.held.with_guarded_label_values(&label),
            held_ms: METRICS.held_ms.with_guarded_label_values(&label),
            poll_failures: METRICS.poll_failures.with_guarded_label_values(&label),
            slots: METRICS.slots.with_guarded_label_values(&label),
        }
    }
}

/// Polls the retained WAL of the target of `monitor` until its last member is gone.
async fn poll_loop(monitor: Weak<Monitor>) {
    let Some(key) = monitor.upgrade().map(|monitor| monitor.key.clone()) else {
        return;
    };
    let target = key.label();
    let metrics = MonitorMetrics::new(&key);
    // The connection to the target and the identity of its database.
    let mut client: Option<(tokio_postgres::Client, DatabaseIdentity)> = None;
    let mut failing = false;
    // The last `max_slot_wal_keep_size` read, to log its changes only.
    let mut last_keep_size: Option<SlotKeepSize> = None;
    let mut last_wal_status: Option<String> = None;
    let mut last_poll = Instant::now();
    tracing::info!(target = %target, "postgres sink WAL retention monitor started");
    loop {
        // The monitor is not kept alive between two reads: it stops with its last member.
        let Some(monitor) = monitor.upgrade() else {
            break;
        };
        let (Some(settings), Some((connection, tcp_keepalive))) =
            (monitor.settings(), monitor.connection())
        else {
            break;
        };
        let held = *monitor.held.borrow();
        let now = Instant::now();
        if held {
            metrics
                .held_ms
                .inc_by(now.duration_since(last_poll).as_millis() as u64);
        }
        last_poll = now;

        // Without a CDC slot of RisingWave on a database of this name, nothing can retain WAL
        // for the budget: no connection, no query (every Postgres sink has a budget by default,
        // most targets have no CDC source).
        if !has_cdc_slot_in_database(&key.database) {
            client = None;
            metrics.slots.set(0);
            metrics.retained_bytes.set(0);
            metrics.max_bytes.set(0);
            if held {
                tracing::info!(target = %target, "postgres sinks write again: no slot of a CDC source left");
                monitor.held.send_replace(false);
            }
            metrics.held.set(0);
            drop(monitor);
            tokio::time::sleep(settings.poll_interval).await;
            continue;
        }

        if client.as_ref().is_none_or(|(client, _)| client.is_closed()) {
            let connect = async {
                let client = create_pg_client(&connection, tcp_keepalive).await?;
                let identity = read_identity(&client).await?;
                anyhow::Ok((client, identity))
            };
            match tokio::time::timeout(READ_TIMEOUT, connect).await {
                Ok(Ok(c)) => client = Some(c),
                Ok(Err(e)) => report_failure(&target, &metrics, &mut failing, &monitor, e),
                Err(_) => report_failure(
                    &target,
                    &metrics,
                    &mut failing,
                    &monitor,
                    anyhow!("timed out connecting to postgres"),
                ),
            }
        }
        if let Some((c, identity)) = &client {
            let slot_names = cdc_slots_on_target(identity, &connection).await;
            metrics.slots.set(slot_names.len() as i64);
            let reading = async {
                let keep_size = read_slot_keep_size(c).await?;
                let reading = read_retained(c, &slot_names).await?;
                anyhow::Ok((keep_size, reading))
            };
            let reading = tokio::time::timeout(READ_TIMEOUT, reading)
                .await
                .unwrap_or_else(|_| Err(anyhow!("timed out reading the retained WAL")));
            match reading {
                Ok((keep_size, reading)) => {
                    if failing {
                        failing = false;
                        tracing::info!(
                            target = %target,
                            "postgres sink WAL retention monitor reads the retained WAL again"
                        );
                    }
                    let thresholds = settings.thresholds(keep_size.bytes());
                    if last_keep_size != Some(keep_size) {
                        last_keep_size = Some(keep_size);
                        log_keep_size(&target, keep_size, &settings, thresholds);
                    }
                    if reading.wal_status != last_wal_status {
                        // Past `max_slot_wal_keep_size` (`unreserved`), the next checkpoint of
                        // Postgres invalidates the slot (`lost`).
                        if matches!(reading.wal_status.as_deref(), Some("unreserved" | "lost")) {
                            tracing::warn!(
                                target = %target,
                                retained_bytes = reading.retained_bytes,
                                slot = ?reading.slot_name,
                                wal_status = ?reading.wal_status,
                                safe_wal_size = ?reading.safe_wal_size,
                                "the slot of a CDC source retains more WAL than max_slot_wal_keep_size"
                            );
                        }
                        last_wal_status = reading.wal_status.clone();
                    }
                    metrics
                        .slot_keep_size
                        .set(keep_size.bytes().map_or(-1, |bytes| bytes as i64));
                    metrics
                        .max_bytes
                        .set(thresholds.map_or(0, |t| t.max_bytes as i64));
                    metrics.retained_bytes.set(reading.retained_bytes as i64);
                    let next =
                        thresholds.is_some_and(|t| t.next_held(held, reading.retained_bytes));
                    if next != held {
                        if next {
                            tracing::warn!(
                                target = %target,
                                retained_bytes = reading.retained_bytes,
                                max_bytes = thresholds.map(|t| t.max_bytes),
                                max_slot_wal_keep_size = ?keep_size,
                                slot = ?reading.slot_name,
                                wal_status = ?reading.wal_status,
                                safe_wal_size = ?reading.safe_wal_size,
                                "postgres sinks hold their writes: too much WAL retained by the slot of a CDC source"
                            );
                        } else {
                            tracing::info!(
                                target = %target,
                                retained_bytes = reading.retained_bytes,
                                resume_bytes = thresholds.map(|t| t.resume_bytes),
                                max_slot_wal_keep_size = ?keep_size,
                                slot = ?reading.slot_name,
                                "postgres sinks write again: retained WAL under the resume size, or no limit"
                            );
                        }
                        monitor.held.send_replace(next);
                    }
                }
                Err(e) => {
                    client = None;
                    report_failure(&target, &metrics, &mut failing, &monitor, e);
                }
            }
        }
        metrics.held.set(*monitor.held.borrow() as i64);
        drop(monitor);
        tokio::time::sleep(settings.poll_interval).await;
    }
    tracing::info!(target = %target, "postgres sink WAL retention monitor stopped");
}

/// Logs the limit read on the target server and the thresholds it gives, at its first read and
/// when it changes (a reload of the configuration of Postgres).
fn log_keep_size(
    target: &str,
    keep_size: SlotKeepSize,
    settings: &WalRetentionSettings,
    thresholds: Option<Thresholds>,
) {
    let explicit_max_bytes = settings.max_bytes;
    match (keep_size, thresholds) {
        (SlotKeepSize::Absent, None) => tracing::info!(
            target = %target,
            "postgres sinks are not held: the server has no max_slot_wal_keep_size (before \
             Postgres 13), its slots retain WAL without limit"
        ),
        (SlotKeepSize::Unlimited, None) => tracing::info!(
            target = %target,
            "postgres sinks are not held: max_slot_wal_keep_size is -1, the slots of the server \
             retain WAL without limit"
        ),
        (SlotKeepSize::Bytes(bytes), None) => tracing::warn!(
            target = %target,
            max_slot_wal_keep_size = bytes,
            "postgres sinks are not held: max_slot_wal_keep_size is 0, Postgres invalidates any \
             slot that falls behind whatever the sinks do"
        ),
        (_, Some(thresholds)) => tracing::info!(
            target = %target,
            max_slot_wal_keep_size = ?keep_size,
            ?explicit_max_bytes,
            max_bytes = thresholds.max_bytes,
            resume_bytes = thresholds.resume_bytes,
            "postgres sinks hold their writes above max_bytes of WAL retained by the slot of a CDC \
             source"
        ),
    }
}

/// A read failed: the sinks write (fail open). The first failure of a series is a warning.
fn report_failure(
    target: &str,
    metrics: &MonitorMetrics,
    failing: &mut bool,
    monitor: &Monitor,
    error: anyhow::Error,
) {
    metrics.poll_failures.inc();
    if !*failing {
        *failing = true;
        tracing::warn!(
            target = %target,
            error = %error.as_report(),
            "postgres sink WAL retention monitor can not read the retained WAL: the sinks write \
             without budget until it can (grant `pg_monitor` to the user of the sink)"
        );
    } else {
        tracing::debug!(target = %target, error = %error.as_report(), "retained WAL read failed again");
    }
    if *monitor.held.borrow() {
        monitor.held.send_replace(false);
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use risingwave_pb::secret::secret::SecretBackend;
    use risingwave_pb::secret::secret_ref::RefAsType;
    use risingwave_pb::secret::{PbSecret, PbSecretMetaBackend};

    use super::*;

    fn settings(max: u64, resume: u64) -> WalRetentionSettings {
        WalRetentionSettings {
            max_bytes: Some(max),
            resume_bytes: Some(resume),
            poll_interval: DEFAULT_POLL_INTERVAL,
        }
    }

    #[test]
    fn test_parse_bytes() {
        assert_eq!(parse_bytes("1024").unwrap(), 1024);
        assert_eq!(parse_bytes("10B").unwrap(), 10);
        assert_eq!(parse_bytes("8kB").unwrap(), 8 << 10);
        assert_eq!(parse_bytes("64MB").unwrap(), 64 << 20);
        assert_eq!(parse_bytes(" 2 gb ").unwrap(), 2 << 30);
        assert_eq!(parse_bytes("1TB").unwrap(), 1 << 40);
        assert!(parse_bytes("").is_err());
        assert!(parse_bytes("MB").is_err());
        assert!(parse_bytes("1.5GB").is_err());
        assert!(parse_bytes("10XB").is_err());
        assert!(parse_bytes("-1").is_err());
        assert!(parse_bytes("99999999999TB").is_err());
    }

    #[test]
    fn test_parse_duration() {
        assert_eq!(parse_duration("5").unwrap(), Duration::from_secs(5));
        assert_eq!(parse_duration("5s").unwrap(), Duration::from_secs(5));
        assert_eq!(parse_duration("500ms").unwrap(), Duration::from_millis(500));
        assert_eq!(parse_duration("2min").unwrap(), Duration::from_secs(120));
        assert_eq!(parse_duration("1h").unwrap(), Duration::from_secs(3600));
        assert!(parse_duration("1d").is_err());
        assert!(parse_duration("s").is_err());
    }

    #[test]
    fn test_parse_setting_bytes() {
        let parse = |setting: &str, unit: Option<&str>| parse_setting_bytes(setting, unit).unwrap();
        // `max_slot_wal_keep_size` is reported in MB.
        assert_eq!(parse("131072", Some("MB")), Some(128 << 30));
        assert_eq!(parse("1024", Some("MB")), Some(1 << 30));
        assert_eq!(parse("0", Some("MB")), Some(0));
        // -1 (any negative value): unlimited.
        assert_eq!(parse("-1", Some("MB")), None);
        assert_eq!(parse("-1", None), None);
        // Every unit of a memory setting, with or without a multiple.
        assert_eq!(parse("10", Some("B")), Some(10));
        assert_eq!(parse("10", Some("kB")), Some(10 << 10));
        assert_eq!(parse("10", Some("8kB")), Some(10 * 8192));
        assert_eq!(parse("10", Some("16MB")), Some(10 * (16 << 20)));
        assert_eq!(parse("3", Some("GB")), Some(3 << 30));
        assert_eq!(parse("2", Some("TB")), Some(2 << 40));
        assert_eq!(parse("7", None), Some(7));
        assert_eq!(parse(" 7 ", Some("")), Some(7));
        assert!(parse_setting_bytes("1.5", Some("MB")).is_err());
        assert!(parse_setting_bytes("on", None).is_err());
        assert!(parse_setting_bytes("10", Some("s")).is_err());
        assert!(parse_setting_bytes("10", Some("XB")).is_err());
        assert!(parse_setting_bytes(&i64::MAX.to_string(), Some("TB")).is_err());
    }

    #[test]
    fn test_settings_from_options() {
        // No option: no threshold of the sink, the one of the server applies.
        let default = WalRetentionSettings::from_options(None, None, None)
            .unwrap()
            .unwrap();
        assert_eq!(default.max_bytes, None);
        assert_eq!(default.resume_bytes, None);
        assert_eq!(default.poll_interval, DEFAULT_POLL_INTERVAL);
        // A resume size alone can not be compared with a threshold yet: accepted.
        let resume = WalRetentionSettings::from_options(None, Some("64GB"), Some("1s"))
            .unwrap()
            .unwrap();
        assert_eq!(
            (resume.max_bytes, resume.resume_bytes),
            (None, Some(64 << 30))
        );
        // Disabled by `off` or `0`, in any case and with any unit; the other options are still
        // checked.
        for off in ["off", "OFF", " Off ", "0", "0MB"] {
            assert_eq!(
                WalRetentionSettings::from_options(Some(off), Some("64GB"), None).unwrap(),
                None
            );
        }
        assert!(WalRetentionSettings::from_options(Some("off"), Some("x"), None).is_err());
        assert!(WalRetentionSettings::from_options(Some("no"), None, None).is_err());
        assert!(WalRetentionSettings::from_options(Some("1MB"), Some("2MB"), None).is_err());
        assert!(WalRetentionSettings::from_options(Some("1MB"), None, Some("10ms")).is_err());

        let explicit = WalRetentionSettings::from_options(Some("1GB"), Some("1GB"), Some("250ms"))
            .unwrap()
            .unwrap();
        assert_eq!(explicit.max_bytes, Some(1 << 30));
        assert_eq!(explicit.resume_bytes, Some(1 << 30));
        assert_eq!(explicit.poll_interval, Duration::from_millis(250));
    }

    #[test]
    fn test_thresholds() {
        let no_option = WalRetentionSettings::from_options(None, None, None)
            .unwrap()
            .unwrap();
        // 95 % of max_slot_wal_keep_size, resume at 80 % of that.
        let t = no_option.thresholds(Some(128 << 30)).unwrap();
        assert_eq!(t.max_bytes, (128u64 << 30) * 95 / 100);
        assert_eq!(t.resume_bytes, t.max_bytes * 8 / 10);
        // Rounded down, without overflow.
        let t = no_option.thresholds(Some(99)).unwrap();
        assert_eq!((t.max_bytes, t.resume_bytes), (94, 75));
        let t = no_option.thresholds(Some(u64::MAX)).unwrap();
        assert_eq!(t.max_bytes, (u64::MAX as u128 * 95 / 100) as u64);
        // Unlimited, or a limit of 0: no threshold.
        assert_eq!(no_option.thresholds(None), None);
        assert_eq!(no_option.thresholds(Some(0)), None);

        // `wal_retention.max_bytes` applies when it is smaller, and alone without limit.
        let capped = settings(1 << 30, 1 << 20);
        let t = capped.thresholds(Some(128 << 30)).unwrap();
        assert_eq!((t.max_bytes, t.resume_bytes), (1 << 30, 1 << 20));
        assert_eq!(capped.thresholds(None), Some(t));
        assert_eq!(capped.thresholds(Some(0)), Some(t));
        // The server is stricter: 95 % of 1MB; the resume size is above it, 80 % applies.
        let t = capped.thresholds(Some(1 << 20)).unwrap();
        assert_eq!(t.max_bytes, (1u64 << 20) * 95 / 100);
        assert_eq!(t.resume_bytes, t.max_bytes * 8 / 10);
        // A resume size alone applies while it is under the threshold.
        let resume = WalRetentionSettings::from_options(None, Some("1GB"), None)
            .unwrap()
            .unwrap();
        let t = resume.thresholds(Some(32 << 30)).unwrap();
        assert_eq!(t.resume_bytes, 1 << 30);
        let t = resume.thresholds(Some(1 << 30)).unwrap();
        assert_eq!(t.resume_bytes, t.max_bytes * 8 / 10);
    }

    #[test]
    fn test_is_explicit_budget() {
        assert!(!is_explicit_budget(None));
        assert!(!is_explicit_budget(Some("off")));
        assert!(!is_explicit_budget(Some("0")));
        assert!(is_explicit_budget(Some("16MB")));
        assert!(is_explicit_budget(Some("garbage")));
    }

    #[test]
    fn test_hysteresis() {
        let s = Thresholds {
            max_bytes: 100,
            resume_bytes: 80,
        };
        // Writing: hold only above the maximum.
        assert!(!s.next_held(false, 0));
        assert!(!s.next_held(false, 100));
        assert!(s.next_held(false, 101));
        // Held: stay held until the resume size is reached.
        assert!(s.next_held(true, 101));
        assert!(s.next_held(true, 90));
        assert!(s.next_held(true, 81));
        assert!(!s.next_held(true, 80));
        assert!(!s.next_held(true, 0));

        // A series of reads.
        let mut held = false;
        let states = [50, 120, 95, 81, 80, 99, 101]
            .map(|retained| {
                held = s.next_held(held, retained);
                held
            })
            .to_vec();
        assert_eq!(states, [false, true, true, true, false, false, true]);
    }

    #[test]
    fn test_combine_takes_smallest() {
        let a = settings(100, 80);
        let b = WalRetentionSettings {
            max_bytes: Some(60),
            resume_bytes: Some(59),
            poll_interval: Duration::from_secs(1),
        };
        let no_option = WalRetentionSettings {
            max_bytes: None,
            resume_bytes: None,
            poll_interval: Duration::from_millis(500),
        };
        assert_eq!(WalRetentionSettings::combine([]), None);
        assert_eq!(WalRetentionSettings::combine([a]), Some(a));
        let combined = WalRetentionSettings::combine([a, b]).unwrap();
        assert_eq!(combined.max_bytes, Some(60));
        assert_eq!(combined.resume_bytes, Some(59));
        assert_eq!(combined.poll_interval, Duration::from_secs(1));
        // A sink without option does not lift the threshold of another one.
        let combined = WalRetentionSettings::combine([no_option, a]).unwrap();
        assert_eq!(combined.max_bytes, Some(100));
        assert_eq!(combined.resume_bytes, Some(80));
        assert_eq!(combined.poll_interval, Duration::from_millis(500));
        assert_eq!(
            WalRetentionSettings::combine([no_option, no_option]),
            Some(no_option)
        );
    }

    fn slot_key(host: &str, port: u16, database: &str, slot_name: &str) -> CdcSlotKey {
        CdcSlotKey {
            host: host.to_owned(),
            port,
            database: database.to_owned(),
            slot_name: slot_name.to_owned(),
        }
    }

    // Only the slots of CDC sources whose upstream is the database of the target count.
    #[test]
    fn test_select_slots() {
        let target = DatabaseIdentity {
            system_identifier: 42,
            database: "app".to_owned(),
        };
        let same = target.clone();
        let other_server = DatabaseIdentity {
            system_identifier: 7,
            database: "app".to_owned(),
        };
        let other_database = DatabaseIdentity {
            system_identifier: 42,
            database: "other".to_owned(),
        };
        // Same server under another name: counts.
        let by_alias = slot_key("10.0.0.5", 5432, "app", "by_alias");
        // Same host and port, but another server answers there now: does not count.
        let moved = slot_key("pg", 5432, "app", "moved");
        // Same server, other database: does not count.
        let other_db = slot_key("pg", 5432, "other", "other_db");
        // Identity unknown: counts only with the host, port and database of the target.
        let unknown_same = slot_key("PG", 5432, "app", "unknown_same");
        let unknown_other_port = slot_key("pg", 5433, "app", "unknown_other_port");
        let unknown_other_host = slot_key("pg-replica", 5432, "app", "unknown_other_host");
        let slots = [
            (&by_alias, Some(&same)),
            (&moved, Some(&other_server)),
            (&other_db, Some(&other_database)),
            (&unknown_same, None),
            (&unknown_other_port, None),
            (&unknown_other_host, None),
        ];
        assert_eq!(
            select_slots(&target, "pg", 5432, slots),
            vec!["by_alias".to_owned(), "unknown_same".to_owned()]
        );
        // No CDC slot: nothing is counted, the budget never holds.
        assert!(select_slots(&target, "pg", 5432, []).is_empty());
    }

    fn pb_slot(source_id: u32, properties: BTreeMap<String, String>) -> PbCdcSlot {
        PbCdcSlot {
            source_id,
            properties: properties.into_iter().collect(),
            secret_refs: Default::default(),
        }
    }

    #[test]
    fn test_cdc_slot_of_source() {
        let mut properties = cdc_properties("pg", "5432", "app", "slot_a");
        properties.insert("connector".to_owned(), "postgres-cdc".to_owned());
        properties.insert("schema.name".to_owned(), "public".to_owned());
        properties.insert("publication.name".to_owned(), "pub".to_owned());
        let secret_refs: BTreeMap<String, PbSecretRef> =
            [("password", 7), ("debezium.some.option", 8)]
                .into_iter()
                .map(|(key, id)| {
                    (
                        key.to_owned(),
                        PbSecretRef {
                            secret_id: id.into(),
                            ref_as: RefAsType::Text as i32,
                        },
                    )
                })
                .collect();
        let slot = cdc_slot_of_source(42, &properties, &secret_refs).unwrap();
        assert_eq!(slot.source_id, 42);
        // Only what names the slot and connects to its upstream.
        let mut keys: Vec<&str> = slot.properties.keys().map(String::as_str).collect();
        keys.sort();
        assert_eq!(
            keys,
            [
                "database.name",
                "hostname",
                "password",
                "port",
                "slot.name",
                "username"
            ]
        );
        let secret_keys: Vec<&str> = slot.secret_refs.keys().map(String::as_str).collect();
        assert_eq!(secret_keys, ["password"]);

        // Other connectors have no slot of a Postgres CDC source.
        for connector in ["mysql-cdc", "kafka", "postgres"] {
            properties.insert("connector".to_owned(), connector.to_owned());
            assert!(cdc_slot_of_source(42, &properties, &secret_refs).is_none());
        }
        properties.remove("connector");
        assert!(cdc_slot_of_source(42, &properties, &secret_refs).is_none());
    }

    // The registry follows the whole lists sent by the meta node: the first one (snapshot), then
    // one with a new source, then one without a dropped source.
    #[test]
    fn test_registry_follows_the_catalog() {
        let mut registry = CdcSlotRegistry::default();
        let a = pb_slot(1, cdc_properties("pg", "5432", "app", "slot_a"));
        let b = pb_slot(2, cdc_properties("pg", "5432", "other", "slot_b"));
        let key_a = slot_key("pg", 5432, "app", "slot_a");
        let key_b = slot_key("pg", 5432, "other", "slot_b");

        registry.replace(std::slice::from_ref(&a));
        assert!(registry.has_slot_in_database("app"));
        assert!(!registry.has_slot_in_database("other"));
        registry.slots.get_mut(&key_a).unwrap().identity = Some(DatabaseIdentity {
            system_identifier: 1,
            database: "app".to_owned(),
        });

        // A new source; the first one keeps the identity of its upstream and takes its new
        // credentials.
        let mut a_altered = cdc_properties("pg", "5432", "app", "slot_a");
        a_altered.insert("password".to_owned(), "new".to_owned());
        registry.replace(&[pb_slot(1, a_altered), b.clone()]);
        assert!(registry.has_slot_in_database("other"));
        let slot_a = registry.slots.get(&key_a).unwrap();
        assert!(slot_a.identity.is_some());
        assert_eq!(slot_a.connection().unwrap().password, "new");
        assert_eq!(slot_a.connection().unwrap().user, "cdc");

        // A source without a slot name (never sent by the meta node, which fills it at CREATE)
        // is skipped.
        let mut no_slot = cdc_properties("pg", "5432", "app", "x");
        no_slot.remove("slot.name");
        registry.replace(&[b.clone(), pb_slot(3, no_slot)]);
        assert!(!registry.has_slot_in_database("app"));
        assert!(registry.slots.contains_key(&key_b));
        assert_eq!(registry.slots.len(), 1);

        // The source of a slot dropped then created again: its identity is read again.
        registry.replace(&[a.clone(), b]);
        assert!(registry.slots.get(&key_a).unwrap().identity.is_none());

        // No CDC source left.
        registry.replace(&[]);
        assert!(registry.slots.is_empty());
    }

    // A secret among the properties is resolved by the compute node, when the connection is made.
    #[test]
    fn test_registry_resolves_secrets() {
        let secret_id = 4_242_001;
        let secret = |value: &[u8]| {
            PbSecret {
                secret_backend: Some(SecretBackend::Meta(PbSecretMetaBackend {
                    value: value.to_vec(),
                })),
            }
            .encode_to_vec()
        };
        let mut properties = cdc_properties("pg", "5432", "app", "slot_secret");
        properties.remove("password");
        let slot = PbCdcSlot {
            source_id: 1,
            properties: properties.into_iter().collect(),
            secret_refs: [(
                "password".to_owned(),
                PbSecretRef {
                    secret_id: secret_id.into(),
                    ref_as: RefAsType::Text as i32,
                },
            )]
            .into_iter()
            .collect(),
        };
        let mut registry = CdcSlotRegistry::default();
        // The secret is not known yet: the slot can not be resolved and is skipped.
        registry.replace(std::slice::from_ref(&slot));
        assert!(registry.slots.is_empty());

        LocalSecretManager::global().add_secret(secret_id.into(), secret(b"first"));
        registry.replace(std::slice::from_ref(&slot));
        let key = slot_key("pg", 5432, "app", "slot_secret");
        assert_eq!(
            registry
                .slots
                .get(&key)
                .unwrap()
                .connection()
                .unwrap()
                .password,
            "first"
        );
        // A secret changed later applies to the next connection.
        LocalSecretManager::global().update_secret(secret_id.into(), secret(b"second"));
        assert_eq!(
            registry
                .slots
                .get(&key)
                .unwrap()
                .connection()
                .unwrap()
                .password,
            "second"
        );
        LocalSecretManager::global().remove_secret(secret_id.into());
    }

    fn connection(host: &str, port: u16, database: &str, user: &str) -> PgConnectionConfig {
        PgConnectionConfig {
            host: host.to_owned(),
            port,
            user: user.to_owned(),
            password: String::new(),
            database: database.to_owned(),
            ssl_mode: Default::default(),
            ssl_root_cert: None,
        }
    }

    // The members of one target share one monitor and its state; other targets have their own.
    // Nothing listens on the port: the monitor fails to read and keeps the sinks writing.
    #[tokio::test]
    async fn test_shared_budget_per_target() {
        let host = "127.0.0.1";
        let port = 1;
        let a = WalRetentionMember::join(
            settings(100, 80),
            connection(host, port, "shared_budget_db", "a"),
            None,
        );
        let b = WalRetentionMember::join(
            settings(50, 10),
            connection(host, port, "shared_budget_db", "b"),
            None,
        );
        let other = WalRetentionMember::join(
            settings(1000, 800),
            connection(host, port, "shared_budget_other", "a"),
            None,
        );
        assert!(Arc::ptr_eq(&a.monitor, &b.monitor));
        assert!(!Arc::ptr_eq(&a.monitor, &other.monitor));
        assert_eq!(a.monitor.settings(), Some(settings(50, 10)));
        assert_eq!(other.monitor.settings(), Some(settings(1000, 800)));
        // The oldest member gives the credentials.
        assert_eq!(a.monitor.connection().unwrap().0.user, "a");

        // The state is shared. Let the monitors run their first read first (no CDC slot: they
        // let the sinks write); the next one is 5 s away.
        tokio::time::sleep(Duration::from_millis(100)).await;
        a.monitor.held.send_replace(true);
        assert!(a.is_held() && b.is_held());
        assert!(!other.is_held());
        let mut b = b;
        let waiter = tokio::spawn(async move {
            b.wait_writable().await;
            b
        });
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        a.monitor.held.send_replace(false);
        let b = waiter.await.unwrap();

        // A member that leaves takes its settings with it.
        let monitor = a.monitor.clone();
        drop(a);
        assert_eq!(monitor.settings(), Some(settings(50, 10)));
        assert_eq!(monitor.connection().unwrap().0.user, "b");
        drop(b);
        assert_eq!(monitor.settings(), None);
        drop(monitor);

        // With no member left, a new sink starts a new monitor.
        let c = WalRetentionMember::join(
            settings(100, 80),
            connection(host, port, "shared_budget_db", "c"),
            None,
        );
        assert_eq!(c.monitor.settings(), Some(settings(100, 80)));
        assert!(!c.is_held());
        drop(other);
    }

    /// A log store whose items are sent by the test.
    struct ChannelLogReader(tokio::sync::mpsc::UnboundedReceiver<(u64, LogStoreReadItem)>);

    impl SinkLogReader for ChannelLogReader {
        async fn start_from(&mut self, _start_offset: Option<u64>) -> LogStoreResult<()> {
            Ok(())
        }

        async fn next_item(&mut self) -> LogStoreResult<(u64, LogStoreReadItem)> {
            self.0.recv().await.ok_or_else(|| anyhow!("closed"))
        }

        fn truncate(
            &mut self,
            _offset: crate::sink::log_store::TruncateOffset,
        ) -> LogStoreResult<()> {
            Ok(())
        }
    }

    // A hold that starts while the sink waits for its next item holds the chunk it then
    // receives, not the barriers. Nothing listens on the port, no CDC slot: the monitor lets
    // the sinks write at its first read, the next one is 5 s away.
    #[tokio::test]
    async fn test_hold_started_while_waiting_for_an_item() {
        use risingwave_common::array::StreamChunk;
        use risingwave_common::array::stream_chunk::StreamChunkTestExt;

        let barrier = || LogStoreReadItem::Barrier {
            is_checkpoint: true,
            new_vnode_bitmap: None,
            is_stop: false,
            schema_change: None,
        };
        let chunk = || LogStoreReadItem::StreamChunk {
            chunk: StreamChunk::from_pretty(" i\n + 1"),
            chunk_id: 0,
        };
        let member = WalRetentionMember::join(
            settings(100, 80),
            connection("127.0.0.1", 1, "hold_while_waiting_db", "a"),
            None,
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
        let monitor = member.monitor.clone();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let reader = tokio::spawn(async move {
            let mut member = member;
            let mut log_reader = ChannelLogReader(rx);
            let mut epochs = vec![];
            for _ in 0..3 {
                epochs.push(member.next_item(&mut log_reader).await.unwrap().0);
            }
            epochs
        });
        // The reader waits for its first item, then the hold starts.
        tokio::time::sleep(Duration::from_millis(50)).await;
        monitor.held.send_replace(true);
        // A barrier goes through.
        tx.send((1, barrier())).unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        // A chunk sent while the reader is blocked before reading.
        tx.send((2, chunk())).unwrap();
        tx.send((2, barrier())).unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!reader.is_finished());
        monitor.held.send_replace(false);
        assert_eq!(reader.await.unwrap(), vec![1, 2, 2]);

        // The chunk is received while not held, the hold starts before it is handed over.
        let member = WalRetentionMember::join(
            settings(100, 80),
            connection("127.0.0.1", 1, "hold_while_waiting_db", "b"),
            None,
        );
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let reader = tokio::spawn(async move {
            let mut member = member;
            let mut log_reader = ChannelLogReader(rx);
            member.next_item(&mut log_reader).await.unwrap().0
        });
        tokio::time::sleep(Duration::from_millis(50)).await;
        // The member is blocked in the read of the log store: start the hold, then send.
        monitor.held.send_replace(true);
        tx.send((3, chunk())).unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!reader.is_finished());
        monitor.held.send_replace(false);
        assert_eq!(reader.await.unwrap(), 3);
    }

    // A monitor that can not read the retained WAL lets the sinks write and counts the failures.
    #[tokio::test]
    async fn test_fail_open() {
        // A CDC slot on a database of this name: the monitor connects, and fails. The only test
        // that sets the slots of the process.
        set_cdc_slots(&[pb_slot(
            1,
            cdc_properties("127.0.0.1", "1", "fail_open_db", "fail_open_slot"),
        )]);
        let member = WalRetentionMember::join(
            WalRetentionSettings {
                max_bytes: Some(1),
                resume_bytes: Some(0),
                poll_interval: MIN_POLL_INTERVAL,
            },
            connection("127.0.0.1", 1, "fail_open_db", "a"),
            None,
        );
        member.monitor.held.send_replace(true);
        let label = [member.monitor.key.label()];
        let failures = METRICS.poll_failures.with_guarded_label_values(&label);
        let mut member = member;
        tokio::time::timeout(Duration::from_secs(30), member.wait_writable())
            .await
            .expect("a monitor that can not read must let the sinks write");
        for _ in 0..300 {
            if failures.get() > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(failures.get() > 0);
    }

    fn cdc_properties(
        host: &str,
        port: &str,
        database: &str,
        slot: &str,
    ) -> BTreeMap<String, String> {
        [
            ("hostname", host),
            ("port", port),
            ("username", "cdc"),
            ("password", ""),
            ("database.name", database),
            ("slot.name", slot),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect()
    }

    // Without a CDC slot on a database of the name of the target, the monitor does not connect
    // (nothing listens on the port: a connection would count failures) and the sinks write.
    #[tokio::test]
    async fn test_no_cdc_slot_no_connection() {
        let mut member = WalRetentionMember::join(
            WalRetentionSettings {
                max_bytes: Some(1),
                resume_bytes: Some(0),
                poll_interval: MIN_POLL_INTERVAL,
            },
            connection("127.0.0.1", 1, "no_cdc_slot_db", "a"),
            None,
        );
        member.monitor.held.send_replace(true);
        let label = [member.monitor.key.label()];
        let failures = METRICS.poll_failures.with_guarded_label_values(&label);
        tokio::time::timeout(Duration::from_secs(30), member.wait_writable())
            .await
            .expect("without a CDC slot the sinks must write");
        tokio::time::sleep(MIN_POLL_INTERVAL * 5).await;
        assert_eq!(failures.get(), 0);
    }
}
