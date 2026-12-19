//! PV metadata registry backed by SQLite.
//!
//! Persists PV archiving configuration and state across restarts.
//! This is metadata only — time-series data lives in PlainPB files.

use std::path::Path;
use std::sync::{Mutex, PoisonError, RwLock};
use std::time::SystemTime;

use chrono::{DateTime, Utc};
use rusqlite::{Connection, OptionalExtension, params};
use tracing::{info, warn};

use crate::types::ArchDbType;

/// Wire protocol the engine should use when subscribing to a PV.
///
/// Selected from a `pva://` / `ca://` prefix on the user-supplied name.
/// Unprefixed names default to [`Protocol::Ca`] for Java EAA parity.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    /// Channel Access (the original EPICS protocol).
    #[default]
    Ca,
    /// pvAccess (structured types, larger payloads).
    Pva,
}

impl Protocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Protocol::Ca => "ca",
            Protocol::Pva => "pva",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "ca" => Some(Protocol::Ca),
            "pva" => Some(Protocol::Pva),
            _ => None,
        }
    }
}

/// Canonicalize a user-supplied PV name to the form the registry stores.
///
/// Java archiver's `PVNames.normalizeChannelName` + `stripPrefixFromName`:
/// - `pva://X` and `ca://X` are protocol hints, not part of the channel name
/// - `X.VAL` and `X` refer to the same EPICS record (`.VAL` is the default field)
///
/// Without this, `archivePV?pv=PV1.VAL` and `archivePV?pv=PV1` would create
/// two separate registry rows that subscribe to the same IOC channel.
pub fn normalize_pv_name(name: &str) -> &str {
    let name = name
        .strip_prefix("pva://")
        .or_else(|| name.strip_prefix("ca://"))
        .unwrap_or(name);
    name.strip_suffix(".VAL").unwrap_or(name)
}

/// The protocol an archive request asked for. A bare name names none,
/// and is archived over CA.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestedProtocol {
    Named(Protocol),
    Unnamed,
}

impl RequestedProtocol {
    /// The protocol to archive with.
    pub fn protocol(self) -> Protocol {
        match self {
            Self::Named(p) => p,
            Self::Unnamed => Protocol::default(),
        }
    }
}

impl From<Protocol> for RequestedProtocol {
    fn from(p: Protocol) -> Self {
        Self::Named(p)
    }
}

/// Like [`normalize_pv_name`] but also reports the protocol the prefix
/// asked for.
pub fn parse_pv_with_protocol(name: &str) -> (RequestedProtocol, &str) {
    let (protocol, rest) = if let Some(rest) = name.strip_prefix("pva://") {
        (Protocol::Pva.into(), rest)
    } else if let Some(rest) = name.strip_prefix("ca://") {
        (Protocol::Ca.into(), rest)
    } else {
        (RequestedProtocol::Unnamed, name)
    };
    (protocol, rest.strip_suffix(".VAL").unwrap_or(rest))
}

/// Strip a trailing `.<FIELD>` suffix (e.g. `.HIHI`, `.LOLO`, `.DESC`) from
/// a PV name, returning the bare PV name. Java's
/// `PVNames.stripFieldNameFromPVName` (c150faad/5b2a7cb4): a query for
/// `BASE.HIHI` should fall back to typeinfo for `BASE` so handlers can
/// surface the field-archived metadata. Returns `None` if there is no
/// field suffix or the suffix contains characters that aren't valid in
/// EPICS record-field names (uppercase letters / digits / underscores).
pub fn strip_field_suffix(name: &str) -> Option<&str> {
    let (base, field) = name.rsplit_once('.')?;
    if base.is_empty() || field.is_empty() {
        return None;
    }
    if !field
        .chars()
        .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
    {
        return None;
    }
    Some(base)
}

/// Reject PV names that, when mapped to a filesystem path, could escape
/// the storage root or do other naughty things. Java archiver enforces a
/// `[A-Za-z0-9_:.\-+\[\]<>;]` allowlist via `PVNames.isValidPVName`; we
/// instead use a conservative blocklist (no `..`, no `/`, no NUL, no
/// leading `.`, no leading-`-`, no whitespace) — strict enough to keep
/// `pv_name_to_key` from generating an absolute or traversal path, but
/// permissive enough not to break existing site naming conventions
/// like `SIM:Sine` and `IOC[A]:val<x>`.
///
/// Called by every registry entry-point (register / import / add_alias)
/// AND by `pv_name_to_key` as defense in depth, so any code path that
/// builds a filesystem name from a PV string fails closed if the
/// HTTP-layer validation is bypassed.
pub fn is_valid_pv_name(name: &str) -> bool {
    if name.is_empty() || name.len() > 256 {
        return false;
    }
    // `/` is the on-disk form of `:` and `-`, so `A/B` would share
    // `A:B`'s partition files.
    if name.contains('/') {
        return false;
    }
    // Leading separator → after pv_name_to_key the result begins with
    // `/`, and `Path::join(root, "/abs/path")` ignores `root` entirely
    // (Rust semantics) → escapes the storage root. Same for the `.` /
    // `-` cases.
    if name.starts_with('.') || name.starts_with('-') || name.starts_with(':') {
        return false;
    }
    for component in name.split(':') {
        // `..` / `.` are obvious traversal. An empty segment (`A::B`,
        // trailing `:`) maps to a `//` in the filesystem path which
        // most OSes collapse but some path-relative tools re-split, so
        // just reject.
        if component.is_empty() || component == ".." || component == "." {
            return false;
        }
    }
    if name.split([':', '-']).any(|c| c == ".." || c == ".") {
        return false;
    }
    !name.chars().any(|c| {
        c == '\0'
            || c == '\\'
            || c.is_whitespace()
            || c.is_control()
            // Reject backslash and other path-shell metacharacters that
            // could surprise downstream tools that re-parse the name.
            || matches!(c, '|' | '&' | ';' | '`' | '$' | '"' | '\'' | '*' | '?')
    })
}

/// Keep `pv`'s archive request, made at `requested_at`, unless one is
/// kept already.
fn insert_archive_request(
    conn: &Connection,
    pv: &str,
    sampling: &RequestedSampling,
    protocol: RequestedProtocol,
    requested_at: &str,
) -> anyhow::Result<()> {
    let (mode, explicit) = match sampling {
        RequestedSampling::Explicit(mode) => (mode, true),
        RequestedSampling::Fallback(mode) => (mode, false),
    };
    let (mode_str, period) = mode.to_db()?;
    let protocol = match protocol {
        RequestedProtocol::Named(p) => Some(p.as_str()),
        RequestedProtocol::Unnamed => None,
    };
    conn.execute(
        "INSERT OR IGNORE INTO archive_requests
         (pv_name, sample_mode, sample_period, explicit, protocol, requested_at)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![pv, mode_str, period, explicit, protocol, requested_at],
    )?;
    Ok(())
}

/// Two PVs with one storage key would write the same partition files.
/// Equal keys imply equal names once the separators are removed, which
/// is what `idx_pv_key_chars` indexes.
fn refuse_shared_storage_key(conn: &Connection, pv_name: &str) -> anyhow::Result<()> {
    let key = crate::storage::plainpb::pv_name_to_key(pv_name);
    let chars = pv_name.replace([':', '-'], "");
    let mut stmt = conn.prepare_cached(
        "SELECT pv_name FROM pv_info
         WHERE replace(replace(pv_name, ':', ''), '-', '') = ?1
           AND alias_for IS NULL AND pv_name != ?2",
    )?;
    let others = stmt.query_map(params![chars, pv_name], |r| r.get::<_, String>(0))?;
    for other in others {
        let other = other?;
        if crate::storage::plainpb::pv_name_to_key(&other) == key {
            anyhow::bail!(
                "'{pv_name}' would share storage with the archived PV '{other}' \
                 (':' and '-' both map to '/')"
            );
        }
    }
    Ok(())
}

/// PV archiving status.
///
/// `Alias` is a sentinel applied to alias rows so they don't appear in
/// status-filtered queries (`pvs_by_status(Active)`, getPVCount, restore
/// loops). Aliases are routing entries, not archive subjects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PvStatus {
    Active,
    Paused,
    Error,
    Inactive,
    Alias,
}

impl PvStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Error => "error",
            Self::Inactive => "inactive",
            Self::Alias => "alias",
        }
    }
}

impl std::str::FromStr for PvStatus {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "active" => Self::Active,
            "paused" => Self::Paused,
            "error" => Self::Error,
            "inactive" => Self::Inactive,
            "alias" => Self::Alias,
            _ => anyhow::bail!("unknown status {s:?}"),
        })
    }
}

/// Sampling mode stored in the registry.
#[derive(Debug, Clone, PartialEq)]
pub enum SampleMode {
    Monitor,
    Scan { period_secs: f64 },
}

/// The sampling an archive request carries. A matching policy replaces
/// a `Fallback` but not an `Explicit` one; Java treats a request that
/// names a samplingperiod as explicit.
#[derive(Debug, Clone, PartialEq)]
pub enum RequestedSampling {
    Explicit(SampleMode),
    Fallback(SampleMode),
}

/// What an archive request did: started archiving its PV, or, the PV
/// not connected, was kept to be tried again, or found the PV already
/// archived or requested (Java's "Already submitted").
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Archived {
    Started,
    Kept,
    AlreadySubmitted,
}

/// An archive request whose PV has not connected yet: Java's archive PV
/// workflow, which outlives a restart.
#[derive(Debug, Clone, PartialEq)]
pub struct ArchiveRequest {
    pub pv_name: String,
    pub sampling: RequestedSampling,
    pub protocol: RequestedProtocol,
    pub requested_at: SystemTime,
}

/// Java's ArchivePVAction.minimumSamplingPeriod default.
pub const MIN_SCAN_PERIOD_SECS: f64 = 0.1;

impl SampleMode {
    /// The period of a scan, `None` for a monitor.
    pub fn scan_period(&self) -> Option<std::time::Duration> {
        match self {
            Self::Monitor => None,
            Self::Scan { period_secs } => Some(std::time::Duration::from_secs_f64(*period_secs)),
        }
    }

    /// A scan every `period_secs`, raised to [`MIN_SCAN_PERIOD_SECS`] as
    /// Java does. A period no timer can run, not finite or past what a
    /// `Duration` holds, is refused.
    pub fn scan(period_secs: f64) -> anyhow::Result<Self> {
        let period = period_secs.max(MIN_SCAN_PERIOD_SECS);
        if !period_secs.is_finite() || std::time::Duration::try_from_secs_f64(period).is_err() {
            anyhow::bail!(
                "sampling period {period_secs} is not a number of seconds a timer can run"
            );
        }
        Ok(Self::Scan {
            period_secs: period,
        })
    }

    fn to_db(&self) -> anyhow::Result<(&str, f64)> {
        match self {
            Self::Monitor => Ok(("monitor", 0.0)),
            Self::Scan { period_secs } if Self::scan(*period_secs)? == *self => {
                Ok(("scan", *period_secs))
            }
            Self::Scan { period_secs } => {
                anyhow::bail!("sampling period {period_secs} is below {MIN_SCAN_PERIOD_SECS}s")
            }
        }
    }

    /// A row an older build wrote may hold a period [`Self::scan`] refuses;
    /// it is read by the same rule, and one with no finite period as a
    /// monitor.
    fn from_db(pv_name: &str, mode: &str, period: f64) -> Self {
        match mode {
            "scan" => Self::scan(period).unwrap_or_else(|e| {
                tracing::warn!(pv = pv_name, "{e}; archiving it as a monitor");
                Self::Monitor
            }),
            _ => Self::Monitor,
        }
    }
}

/// A PV record in the registry.
#[derive(Debug, Clone)]
pub struct PvRecord {
    pub pv_name: String,
    pub dbr_type: ArchDbType,
    pub sample_mode: SampleMode,
    pub status: PvStatus,
    pub element_count: i32,
    pub last_timestamp: Option<SystemTime>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub prec: Option<String>,
    pub egu: Option<String>,
    /// When set, this row is an alias pointing at another PV name.
    /// Lookups should resolve to that target before reading/writing data.
    pub alias_for: Option<String>,
    /// Names of EPICS metadata fields (e.g. ["HIHI","LOLO","EGU"]) that the
    /// engine should sample alongside the main value and attach to events.
    pub archive_fields: Vec<String>,
    /// Name of the policy that selected this PV's sampling configuration.
    pub policy_name: Option<String>,
    /// Wire protocol the engine subscribes with — selected from the
    /// `pva://` / `ca://` prefix at archive_pv time. Defaults to
    /// [`Protocol::Ca`] for legacy rows.
    pub protocol: Protocol,
}

/// SQLite-backed PV metadata registry.
pub struct PvRegistry {
    conn: Mutex<Connection>,
    /// Told the name of each kept archive request a row for the name
    /// ends, whoever wrote the row: the engine keeps the request too.
    request_ended: RwLock<Option<RequestEnded>>,
}

type RequestEnded = Box<dyn Fn(&str) + Send + Sync>;

/// The row [`PvRegistry::import_pv`] writes over: none, for a name no
/// row has, or the one already under the name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportOver {
    Nothing,
    Row,
}

impl PvRegistry {
    fn lock_conn(&self) -> anyhow::Result<std::sync::MutexGuard<'_, Connection>> {
        self.conn
            .lock()
            .map_err(|e| anyhow::anyhow!("PV registry lock poisoned: {e}"))
    }

    /// Open (or create) the registry database at the given path.
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        let conn = Connection::open(path)?;
        let registry = Self {
            conn: Mutex::new(conn),
            request_ended: RwLock::new(None),
        };
        registry.init_schema()?;
        Ok(registry)
    }

    /// Create an in-memory registry (for testing).
    pub fn in_memory() -> anyhow::Result<Self> {
        let conn = Connection::open_in_memory()?;
        let registry = Self {
            conn: Mutex::new(conn),
            request_ended: RwLock::new(None),
        };
        registry.init_schema()?;
        Ok(registry)
    }

    fn init_schema(&self) -> anyhow::Result<()> {
        let conn = self.lock_conn()?;
        // Step 1: create the table (idempotent) and indexes that don't depend
        // on columns added by later migrations.
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS pv_info (
                pv_name         TEXT PRIMARY KEY NOT NULL,
                dbr_type        INTEGER NOT NULL,
                sample_mode     TEXT NOT NULL DEFAULT 'monitor',
                sample_period   REAL NOT NULL DEFAULT 0.0,
                status          TEXT NOT NULL DEFAULT 'active',
                element_count   INTEGER NOT NULL DEFAULT 1,
                last_timestamp  TEXT,
                created_at      TEXT NOT NULL,
                updated_at      TEXT NOT NULL,
                prec            TEXT,
                egu             TEXT,
                alias_for       TEXT,
                archive_fields  TEXT,
                policy_name     TEXT,
                protocol        TEXT NOT NULL DEFAULT 'ca'
            );

            CREATE INDEX IF NOT EXISTS idx_pv_status ON pv_info(status);
            CREATE INDEX IF NOT EXISTS idx_pv_prefix ON pv_info(pv_name COLLATE NOCASE);

            CREATE TABLE IF NOT EXISTS archive_requests (
                pv_name         TEXT PRIMARY KEY NOT NULL,
                sample_mode     TEXT NOT NULL,
                sample_period   REAL NOT NULL,
                explicit        INTEGER NOT NULL,
                protocol        TEXT,
                requested_at    TEXT NOT NULL
            );
            ",
        )?;
        // Step 2: migrations for tables created with older schemas. Each statement
        // runs independently because SQLite stops on the first duplicate-column
        // error when batched. Only "duplicate column" errors are silently
        // accepted; disk-full / lock / corruption errors must surface.
        for stmt in [
            "ALTER TABLE pv_info ADD COLUMN prec TEXT",
            "ALTER TABLE pv_info ADD COLUMN egu TEXT",
            "ALTER TABLE pv_info ADD COLUMN alias_for TEXT",
            "ALTER TABLE pv_info ADD COLUMN archive_fields TEXT",
            "ALTER TABLE pv_info ADD COLUMN policy_name TEXT",
            "ALTER TABLE pv_info ADD COLUMN protocol TEXT NOT NULL DEFAULT 'ca'",
        ] {
            match conn.execute(stmt, []) {
                Ok(_) => {}
                Err(e) if is_duplicate_column_error(&e) => {}
                Err(e) => return Err(e.into()),
            }
        }
        // Step 3: indexes that reference newly-added columns. Done after ALTER
        // so an upgraded database has the columns to index.
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_pv_alias \
             ON pv_info(alias_for) WHERE alias_for IS NOT NULL;
             CREATE INDEX IF NOT EXISTS idx_pv_key_chars \
             ON pv_info(replace(replace(pv_name, ':', ''), '-', ''));",
        )?;
        // Step 4: rows registered before the element-count rule lived
        // here hold a scalar dbr_type with element_count > 1 (CA
        // arrays). Every sample of such a PV is refused as a type
        // change, so promote them once. No partition needs converting:
        // the encoder refused every array sample before a file with
        // the scalar header could be created.
        let legacy: Vec<(String, i32, i32)> = {
            let mut stmt = conn.prepare(
                "SELECT pv_name, dbr_type, element_count FROM pv_info WHERE element_count > 1",
            )?;
            let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
            rows.collect::<Result<_, _>>()?
        };
        let now = Utc::now().to_rfc3339();
        for (pv_name, stored, element_count) in legacy {
            let Some(current) = ArchDbType::from_i32(stored) else {
                continue;
            };
            let wanted = current.with_element_count(element_count);
            if wanted != current {
                conn.execute(
                    "UPDATE pv_info SET dbr_type = ?1, updated_at = ?2 WHERE pv_name = ?3",
                    params![wanted as i32, now, pv_name],
                )?;
                warn!(
                    pv = pv_name,
                    from = ?current,
                    to = ?wanted,
                    element_count,
                    "Promoted array PV to its waveform type"
                );
            }
        }
        info!("PV registry schema initialized");
        Ok(())
    }

    /// Register a new PV for archiving with default CA protocol.
    /// Backwards-compatible wrapper around [`register_pv_with_protocol`].
    pub fn register_pv(
        &self,
        pv_name: &str,
        dbr_type: ArchDbType,
        sample_mode: &SampleMode,
        element_count: i32,
    ) -> anyhow::Result<Option<ArchiveRequest>> {
        self.register_pv_with_protocol(pv_name, dbr_type, sample_mode, element_count, Protocol::Ca)
    }

    /// Register a new PV for archiving, recording which wire protocol the
    /// engine should use (CA vs PVA); the archive request it ended, which
    /// [`Self::unregister_pv`] gives back.
    pub fn register_pv_with_protocol(
        &self,
        pv_name: &str,
        dbr_type: ArchDbType,
        sample_mode: &SampleMode,
        element_count: i32,
        protocol: Protocol,
    ) -> anyhow::Result<Option<ArchiveRequest>> {
        if !is_valid_pv_name(pv_name) {
            anyhow::bail!("invalid PV name: {pv_name:?}");
        }
        // Arrays archive as waveforms whatever scalar type the caller
        // derived from the channel; this is the one place the rule
        // is applied, so no writer can store a scalar array row.
        let dbr_type = dbr_type.with_element_count(element_count);
        let conn = self.lock_conn()?;
        // Registering makes the name a real PV; an alias row must not
        // be turned into one silently. The UPSERT below keeps
        // alias_for, so such a row would archive in-process yet be
        // filtered out of every restore query (`alias_for IS NULL`)
        // and vanish at the next restart.
        let existing: Option<(i32, Option<String>)> = conn
            .query_row(
                "SELECT dbr_type, alias_for FROM pv_info WHERE pv_name = ?1",
                params![pv_name],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((_, Some(target))) = &existing {
            anyhow::bail!("'{pv_name}' is an alias for '{target}'; archive the target PV instead");
        }
        refuse_shared_storage_key(&conn, pv_name)?;
        // Only changeTypeForPV (retype_pv, after converting the stored
        // partitions) may change a PV's type. A re-archive that finds
        // another native type at the IOC would flip the registry while
        // the current partition keeps its header type, and every append
        // would be refused until that partition rolls.
        if let Some((existing_type, None)) = existing
            && existing_type != dbr_type as i32
        {
            anyhow::bail!(
                "'{pv_name}' is registered as {:?}; re-archiving cannot change it to \
                 {dbr_type:?} — use changeTypeForPV",
                ArchDbType::from_i32(existing_type)
            );
        }
        let now = Utc::now().to_rfc3339();
        let (mode_str, period) = sample_mode.to_db()?;

        // UPSERT, not INSERT OR REPLACE: REPLACE deletes the row and
        // re-inserts only the columns named here, which nulled
        // last_timestamp, prec, egu, alias_for, archive_fields and
        // policy_name every time an already-archived PV was
        // re-registered (a repeated archivePV, a restart-time
        // re-archive). Only the columns this call owns are updated.
        conn.execute(
            "INSERT INTO pv_info
             (pv_name, dbr_type, sample_mode, sample_period, status, element_count, created_at, updated_at, protocol)
             VALUES (?1, ?2, ?3, ?4, 'active', ?5, ?6, ?6, ?7)
             ON CONFLICT(pv_name) DO UPDATE SET
                 dbr_type = excluded.dbr_type,
                 sample_mode = excluded.sample_mode,
                 sample_period = excluded.sample_period,
                 status = 'active',
                 element_count = excluded.element_count,
                 updated_at = excluded.updated_at,
                 protocol = excluded.protocol",
            params![pv_name, dbr_type as i32, mode_str, period, element_count, now, protocol.as_str()],
        )?;
        self.end_archive_request(&conn, pv_name)
    }

    /// Update PV status (active, paused, error).
    pub fn set_status(&self, pv_name: &str, status: PvStatus) -> anyhow::Result<bool> {
        let conn = self.lock_conn()?;
        let now = Utc::now().to_rfc3339();
        let rows = conn.execute(
            "UPDATE pv_info SET status = ?1, updated_at = ?2 WHERE pv_name = ?3",
            params![status.as_str(), now, pv_name],
        )?;
        Ok(rows > 0)
    }

    /// Update the last known timestamp for a PV.
    pub fn update_last_timestamp(
        &self,
        pv_name: &str,
        timestamp: SystemTime,
    ) -> anyhow::Result<()> {
        // Single-PV form of `batch_update_timestamps`, which is the one
        // owner of the last_timestamp commit rule (never regress). A
        // second, unguarded UPDATE here would let any caller move the
        // watermark backwards.
        self.batch_update_timestamps(&[(pv_name, timestamp)])
    }

    /// Remove a PV from the registry entirely.
    pub fn remove_pv(&self, pv_name: &str) -> anyhow::Result<bool> {
        let conn = self.lock_conn()?;
        let rows = conn.execute("DELETE FROM pv_info WHERE pv_name = ?1", params![pv_name])?;
        Ok(rows > 0)
    }

    /// Get a single PV record.
    pub fn get_pv(&self, pv_name: &str) -> anyhow::Result<Option<PvRecord>> {
        let conn = self.lock_conn()?;
        conn.query_row(
            "SELECT pv_name, dbr_type, sample_mode, sample_period, status, element_count,
                    last_timestamp, created_at, updated_at, prec, egu,
                    alias_for, archive_fields, policy_name, protocol
             FROM pv_info WHERE pv_name = ?1",
            params![pv_name],
            row_to_record,
        )
        .optional()
        .map_err(Into::into)
    }

    /// List all real PV names (alias rows excluded). Use
    /// [`Self::expanded_pv_names`] to include aliases.
    pub fn all_pv_names(&self) -> anyhow::Result<Vec<String>> {
        let conn = self.lock_conn()?;
        let mut stmt =
            conn.prepare("SELECT pv_name FROM pv_info WHERE alias_for IS NULL ORDER BY pv_name")?;
        let names = stmt
            .query_map([], |row| row.get(0))?
            .collect::<Result<Vec<String>, _>>()?;
        Ok(names)
    }

    /// List all real PVs with a given status. Alias rows have
    /// `status='alias'` and are excluded from every other-status query.
    pub fn pvs_by_status(&self, status: PvStatus) -> anyhow::Result<Vec<PvRecord>> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT pv_name, dbr_type, sample_mode, sample_period, status, element_count,
                    last_timestamp, created_at, updated_at, prec, egu,
                    alias_for, archive_fields, policy_name, protocol
             FROM pv_info WHERE status = ?1 ORDER BY pv_name",
        )?;
        let records = stmt
            .query_map(params![status.as_str()], row_to_record)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(records)
    }

    /// Match real PV names by glob pattern (SQL GLOB). Excludes aliases.
    pub fn matching_pvs(&self, pattern: &str) -> anyhow::Result<Vec<String>> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT pv_name FROM pv_info
             WHERE pv_name GLOB ?1 AND alias_for IS NULL
             ORDER BY pv_name",
        )?;
        let names = stmt
            .query_map(params![pattern], |row| row.get(0))?
            .collect::<Result<Vec<String>, _>>()?;
        Ok(names)
    }

    /// Match PV names by glob pattern, INCLUDING alias rows. Java's
    /// `getMatchingPVs` returns aliases too (c61f1579) — without this an
    /// admin walking the inventory by glob silently misses every alias.
    /// Internal callers that only want real PVs (engine, reports) stay
    /// on `matching_pvs`.
    pub fn matching_pvs_expanded(&self, pattern: &str) -> anyhow::Result<Vec<String>> {
        let conn = self.lock_conn()?;
        let mut stmt =
            conn.prepare("SELECT pv_name FROM pv_info WHERE pv_name GLOB ?1 ORDER BY pv_name")?;
        let names = stmt
            .query_map(params![pattern], |row| row.get(0))?
            .collect::<Result<Vec<String>, _>>()?;
        Ok(names)
    }

    /// Count real PVs, optionally filtered by status. Excludes aliases.
    pub fn count(&self, status: Option<PvStatus>) -> anyhow::Result<u64> {
        let conn = self.lock_conn()?;
        let count: u64 = match status {
            Some(s) => conn.query_row(
                "SELECT COUNT(*) FROM pv_info
                 WHERE status = ?1 AND alias_for IS NULL",
                params![s.as_str()],
                |row| row.get(0),
            )?,
            None => conn.query_row(
                "SELECT COUNT(*) FROM pv_info WHERE alias_for IS NULL",
                [],
                |row| row.get(0),
            )?,
        };
        Ok(count)
    }

    /// Batch update last timestamps (for periodic flush).
    ///
    /// `last_timestamp` is the registry's record of the newest sample
    /// durably archived for a PV; it MUST be non-decreasing. The registry
    /// is the single owner of that value, so the monotonic invariant is
    /// enforced HERE — at the write boundary — instead of trusting every
    /// caller to pre-max. An out-of-order or stale commit (e.g. a late
    /// flush-success report for a PV whose newer timestamp already
    /// landed) is dropped rather than regressing the stored value
    /// backwards, which would let retrieval and the next ETL scan see an
    /// older `last_event` than data already on disk.
    pub fn batch_update_timestamps(&self, updates: &[(&str, SystemTime)]) -> anyhow::Result<()> {
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;
        let now = Utc::now().to_rfc3339();
        {
            let mut select = tx.prepare("SELECT last_timestamp FROM pv_info WHERE pv_name = ?1")?;
            let mut update = tx.prepare(
                "UPDATE pv_info SET last_timestamp = ?1, updated_at = ?2 WHERE pv_name = ?3",
            )?;
            for (pv_name, ts) in updates {
                let new_dt = DateTime::<Utc>::from(*ts);
                // Compare by PARSED instant, not RFC3339 string order:
                // only advance when strictly newer. A NULL / missing /
                // unparseable stored value has nothing valid to preserve,
                // so it is overwritten.
                let stored: Option<Option<String>> = select
                    .query_row(params![pv_name], |row| row.get(0))
                    .optional()?;
                let advance = match stored {
                    Some(Some(s)) => DateTime::parse_from_rfc3339(&s)
                        .map(|cur| new_dt > cur.with_timezone(&Utc))
                        .unwrap_or(true),
                    _ => true,
                };
                if advance {
                    update.execute(params![new_dt.to_rfc3339(), now, pv_name])?;
                }
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// Get real PVs added since a given time (aliases excluded).
    pub fn recently_added_pvs(&self, since: SystemTime) -> anyhow::Result<Vec<PvRecord>> {
        let conn = self.lock_conn()?;
        let since_str = DateTime::<Utc>::from(since).to_rfc3339();
        let mut stmt = conn.prepare(
            "SELECT pv_name, dbr_type, sample_mode, sample_period, status, element_count,
                    last_timestamp, created_at, updated_at, prec, egu,
                    alias_for, archive_fields, policy_name, protocol
             FROM pv_info WHERE created_at >= ?1 AND alias_for IS NULL
             ORDER BY created_at DESC",
        )?;
        let records = stmt
            .query_map(params![since_str], row_to_record)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(records)
    }

    /// Get real PVs modified since a given time (aliases excluded).
    pub fn recently_modified_pvs(&self, since: SystemTime) -> anyhow::Result<Vec<PvRecord>> {
        let conn = self.lock_conn()?;
        let since_str = DateTime::<Utc>::from(since).to_rfc3339();
        let mut stmt = conn.prepare(
            "SELECT pv_name, dbr_type, sample_mode, sample_period, status, element_count,
                    last_timestamp, created_at, updated_at, prec, egu,
                    alias_for, archive_fields, policy_name, protocol
             FROM pv_info WHERE updated_at >= ?1 AND alias_for IS NULL
             ORDER BY updated_at DESC",
        )?;
        let records = stmt
            .query_map(params![since_str], row_to_record)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(records)
    }

    /// Update the sample mode and period for a PV.
    pub fn update_sample_mode(&self, pv_name: &str, mode: &SampleMode) -> anyhow::Result<bool> {
        let conn = self.lock_conn()?;
        let now = Utc::now().to_rfc3339();
        let (mode_str, period) = mode.to_db()?;
        let rows = conn.execute(
            "UPDATE pv_info SET sample_mode = ?1, sample_period = ?2, updated_at = ?3 WHERE pv_name = ?4",
            params![mode_str, period, now, pv_name],
        )?;
        Ok(rows > 0)
    }

    /// Set a PV's DBR type: changeTypeForPV's, once it has converted the
    /// PV's stored partitions to `dbr_type`.
    pub fn retype_pv(&self, pv_name: &str, dbr_type: ArchDbType) -> anyhow::Result<bool> {
        let conn = self.lock_conn()?;
        let rows = conn.execute(
            "UPDATE pv_info SET dbr_type = ?1, updated_at = ?2 WHERE pv_name = ?3",
            params![dbr_type as i32, Utc::now().to_rfc3339(), pv_name],
        )?;
        Ok(rows > 0)
    }

    /// Update PREC and EGU metadata for a PV.
    pub fn update_metadata(
        &self,
        pv_name: &str,
        prec: Option<&str>,
        egu: Option<&str>,
    ) -> anyhow::Result<bool> {
        let conn = self.lock_conn()?;
        let now = Utc::now().to_rfc3339();
        let rows = conn.execute(
            "UPDATE pv_info SET prec = COALESCE(?1, prec), egu = COALESCE(?2, egu), updated_at = ?3 WHERE pv_name = ?4",
            params![prec, egu, now, pv_name],
        )?;
        Ok(rows > 0)
    }

    /// Import a PV with all fields in a single SQL operation.
    /// Used during config import to atomically set status, created_at, and metadata.
    /// With no `status`, a row already there keeps its own and a new one
    /// starts paused. Writes only over what `over` names, and is false,
    /// writing nothing, when the name's row is otherwise.
    #[allow(clippy::too_many_arguments)]
    pub fn import_pv(
        &self,
        pv_name: &str,
        over: ImportOver,
        dbr_type: ArchDbType,
        sample_mode: &SampleMode,
        element_count: i32,
        status: Option<PvStatus>,
        created_at: Option<&str>,
        prec: Option<&str>,
        egu: Option<&str>,
        alias_for: Option<&str>,
        archive_fields: &[String],
        policy_name: Option<&str>,
        protocol: Protocol,
    ) -> anyhow::Result<bool> {
        if !is_valid_pv_name(pv_name) {
            anyhow::bail!("invalid PV name: {pv_name:?}");
        }
        if let Some(target) = alias_for
            && !is_valid_pv_name(target)
        {
            anyhow::bail!("invalid alias target: {target:?}");
        }
        // Every other-status query leaves alias rows out by this status.
        let keep_status = status.is_none();
        let status = match (alias_for, status) {
            (Some(_), _) => PvStatus::Alias,
            (None, Some(PvStatus::Alias)) => anyhow::bail!("'{pv_name}' is an alias of no PV"),
            (None, status) => status.unwrap_or(PvStatus::Paused),
        };
        let dbr_type = dbr_type.with_element_count(element_count);
        let conn = self.lock_conn()?;
        match alias_for {
            None => refuse_shared_storage_key(&conn, pv_name)?,
            // An alias lives with its PV, where a change to it is sent.
            Some(target) => {
                let target_alias: Option<Option<String>> = conn
                    .query_row(
                        "SELECT alias_for FROM pv_info WHERE pv_name = ?1",
                        params![target],
                        |r| r.get(0),
                    )
                    .optional()?;
                match target_alias {
                    None => anyhow::bail!("alias target '{target}' is not a PV here"),
                    Some(Some(_)) => anyhow::bail!(
                        "alias target '{target}' is itself an alias; aliases of aliases are not allowed"
                    ),
                    Some(None) => {}
                }
            }
        }
        let stored: Option<(i32, bool)> = conn
            .query_row(
                "SELECT dbr_type, alias_for IS NOT NULL FROM pv_info WHERE pv_name = ?1",
                params![pv_name],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        // Decided under the lock the write takes: a row made or removed
        // since the caller looked is neither written over nor made again.
        if stored.is_some() != (over == ImportOver::Row) {
            return Ok(false);
        }
        // A PV's channel keeps running under its name, which an alias row
        // would route elsewhere; only addAlias, removeAlias and deletePV
        // change what a name is.
        if let Some((_, stored_alias)) = stored
            && stored_alias != alias_for.is_some()
        {
            match stored_alias {
                true => anyhow::bail!("'{pv_name}' is an alias; an import cannot make it a PV"),
                false => anyhow::bail!("'{pv_name}' is a PV; an import cannot make it an alias"),
            }
        }
        if let Some((stored, _)) = stored
            && stored != dbr_type as i32
        {
            anyhow::bail!(
                "'{pv_name}' is registered as {:?}; an import cannot change it to \
                 {dbr_type:?} — use changeTypeForPV",
                ArchDbType::from_i32(stored)
            );
        }
        let now = Utc::now().to_rfc3339();
        let (mode_str, period) = sample_mode.to_db()?;
        let created = created_at.unwrap_or(&now);
        let archive_fields_json = if archive_fields.is_empty() {
            None
        } else {
            Some(serde_json::to_string(archive_fields)?)
        };

        // UPSERT, not INSERT OR REPLACE (see `register_pv`): REPLACE
        // re-inserted the row without last_timestamp, so putPVTypeInfo
        // and changeTypeForPV on an archived PV dropped its committed
        // high-water and the next restart stored the connect-time
        // redelivery again. An import owns every column but that one.
        conn.execute(
            "INSERT INTO pv_info
             (pv_name, dbr_type, sample_mode, sample_period, status, element_count,
              created_at, updated_at, prec, egu, alias_for, archive_fields, policy_name, protocol)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
             ON CONFLICT(pv_name) DO UPDATE SET
                 dbr_type = excluded.dbr_type,
                 sample_mode = excluded.sample_mode,
                 sample_period = excluded.sample_period,
                 status = CASE WHEN ?15 THEN pv_info.status ELSE excluded.status END,
                 element_count = excluded.element_count,
                 created_at = excluded.created_at,
                 updated_at = excluded.updated_at,
                 prec = excluded.prec,
                 egu = excluded.egu,
                 alias_for = excluded.alias_for,
                 archive_fields = excluded.archive_fields,
                 policy_name = excluded.policy_name,
                 protocol = excluded.protocol",
            params![
                pv_name,
                dbr_type as i32,
                mode_str,
                period,
                status.as_str(),
                element_count,
                created,
                now,
                prec,
                egu,
                alias_for,
                archive_fields_json,
                policy_name,
                protocol.as_str(),
                keep_status,
            ],
        )?;
        self.end_archive_request(&conn, pv_name).map(|_| true)
    }

    /// Set or clear the archive_fields list for a PV.
    pub fn update_archive_fields(&self, pv_name: &str, fields: &[String]) -> anyhow::Result<bool> {
        let conn = self.lock_conn()?;
        let now = Utc::now().to_rfc3339();
        let json = if fields.is_empty() {
            None
        } else {
            Some(serde_json::to_string(fields)?)
        };
        let rows = conn.execute(
            "UPDATE pv_info SET archive_fields = ?1, updated_at = ?2 WHERE pv_name = ?3",
            params![json, now, pv_name],
        )?;
        Ok(rows > 0)
    }

    /// Set or clear the policy_name on a PV.
    pub fn update_policy_name(
        &self,
        pv_name: &str,
        policy_name: Option<&str>,
    ) -> anyhow::Result<bool> {
        let conn = self.lock_conn()?;
        let now = Utc::now().to_rfc3339();
        let rows = conn.execute(
            "UPDATE pv_info SET policy_name = ?1, updated_at = ?2 WHERE pv_name = ?3",
            params![policy_name, now, pv_name],
        )?;
        Ok(rows > 0)
    }

    /// Add an alias `alias` that points at the existing PV `target`.
    /// Fails if target does not exist or if `alias` already maps elsewhere.
    /// The alias row mirrors target's dbr_type/sample_mode/element_count for
    /// display, but `alias_for` distinguishes it from real PVs.
    pub fn add_alias(&self, alias: &str, target: &str) -> anyhow::Result<()> {
        if alias == target {
            anyhow::bail!("alias and target must differ");
        }
        if !is_valid_pv_name(alias) {
            anyhow::bail!("invalid alias name: {alias:?}");
        }
        if !is_valid_pv_name(target) {
            anyhow::bail!("invalid alias target: {target:?}");
        }
        let conn = self.lock_conn()?;
        // Resolve target (must be a real PV, not itself an alias).
        let row: Option<(i32, String, f64, i32, Option<String>)> = conn
            .query_row(
                "SELECT dbr_type, sample_mode, sample_period, element_count, alias_for
                 FROM pv_info WHERE pv_name = ?1",
                params![target],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .optional()?;
        let (dbr_type, mode, period, ec, target_alias) =
            row.ok_or_else(|| anyhow::anyhow!("target PV '{target}' not found"))?;
        if target_alias.is_some() {
            anyhow::bail!(
                "target PV '{target}' is itself an alias; aliases of aliases are not allowed"
            );
        }
        // Reject if `alias` already exists either as a real PV or different alias.
        let existing: Option<Option<String>> = conn
            .query_row(
                "SELECT alias_for FROM pv_info WHERE pv_name = ?1",
                params![alias],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(existing_alias) = existing {
            if existing_alias.as_deref() == Some(target) {
                return Ok(()); // idempotent
            }
            anyhow::bail!("'{alias}' already exists in registry");
        }
        let now = Utc::now().to_rfc3339();
        conn.execute(
            "INSERT INTO pv_info
             (pv_name, dbr_type, sample_mode, sample_period, status, element_count,
              created_at, updated_at, alias_for)
             VALUES (?1, ?2, ?3, ?4, 'alias', ?5, ?6, ?6, ?7)",
            params![alias, dbr_type, mode, period, ec, now, target],
        )?;
        self.end_archive_request(&conn, alias).map(drop)
    }

    /// Tell `ended` the name of each kept archive request a row for the
    /// name ends from now on, in place of whatever was told before.
    pub fn on_archive_request_ended(&self, ended: impl Fn(&str) + Send + Sync + 'static) {
        *self
            .request_ended
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(Box::new(ended));
    }

    /// A name with a row is no longer waiting to be archived; the request
    /// it ended, if one was kept.
    fn end_archive_request(
        &self,
        conn: &Connection,
        pv: &str,
    ) -> anyhow::Result<Option<ArchiveRequest>> {
        let request = conn
            .query_row(
                "SELECT pv_name, sample_mode, sample_period, explicit, protocol, requested_at
                 FROM archive_requests WHERE pv_name = ?1",
                params![pv],
                row_to_archive_request,
            )
            .optional()?;
        conn.execute(
            "DELETE FROM archive_requests WHERE pv_name = ?1",
            params![pv],
        )?;
        if request.is_some()
            && let Some(ended) = &*self
                .request_ended
                .read()
                .unwrap_or_else(PoisonError::into_inner)
        {
            ended(pv);
        }
        Ok(request)
    }

    /// Keep `pv`'s archive request until its PV connects; a request
    /// already kept keeps its first time. When it was first made.
    pub fn put_archive_request(
        &self,
        pv: &str,
        sampling: &RequestedSampling,
        protocol: RequestedProtocol,
    ) -> anyhow::Result<SystemTime> {
        let conn = self.lock_conn()?;
        insert_archive_request(&conn, pv, sampling, protocol, &Utc::now().to_rfc3339())?;
        let request = conn.query_row(
            "SELECT pv_name, sample_mode, sample_period, explicit, protocol, requested_at
             FROM archive_requests WHERE pv_name = ?1",
            params![pv],
            row_to_archive_request,
        )?;
        Ok(request.requested_at)
    }

    /// Whether an archive request for `pv` is kept.
    pub fn has_archive_request(&self, pv: &str) -> anyhow::Result<bool> {
        let kept = self
            .lock_conn()?
            .query_row(
                "SELECT 1 FROM archive_requests WHERE pv_name = ?1",
                params![pv],
                |_| Ok(()),
            )
            .optional()?;
        Ok(kept.is_some())
    }

    /// Undo the registration of `pv` that ended `request`: the row goes
    /// and the request is kept again as it was.
    pub fn unregister_pv(&self, pv: &str, request: Option<&ArchiveRequest>) -> anyhow::Result<()> {
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM pv_info WHERE pv_name = ?1", params![pv])?;
        if let Some(r) = request {
            let requested_at = DateTime::<Utc>::from(r.requested_at).to_rfc3339();
            insert_archive_request(&tx, pv, &r.sampling, r.protocol, &requested_at)?;
        }
        tx.commit()?;
        Ok(())
    }

    /// Forget `pv`'s archive request: its PV was archived, or the request
    /// was aborted or given up.
    pub fn remove_archive_request(&self, pv: &str) -> anyhow::Result<()> {
        self.lock_conn()?.execute(
            "DELETE FROM archive_requests WHERE pv_name = ?1",
            params![pv],
        )?;
        Ok(())
    }

    /// The archive requests kept, oldest first.
    pub fn archive_requests(&self) -> anyhow::Result<Vec<ArchiveRequest>> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT pv_name, sample_mode, sample_period, explicit, protocol, requested_at
             FROM archive_requests ORDER BY requested_at, pv_name",
        )?;
        let requests = stmt
            .query_map([], row_to_archive_request)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(requests)
    }

    /// Remove an alias row. Returns true if removed, false if the row was not
    /// an alias or did not exist. Real PVs are not removed by this method.
    pub fn remove_alias(&self, alias: &str) -> anyhow::Result<bool> {
        let conn = self.lock_conn()?;
        let rows = conn.execute(
            "DELETE FROM pv_info WHERE pv_name = ?1 AND alias_for IS NOT NULL",
            params![alias],
        )?;
        Ok(rows > 0)
    }

    /// If `name` is an alias, return its target. Returns None if `name` is
    /// already a real PV or does not exist.
    pub fn resolve_alias(&self, name: &str) -> anyhow::Result<Option<String>> {
        let conn = self.lock_conn()?;
        let row: Option<Option<String>> = conn
            .query_row(
                "SELECT alias_for FROM pv_info WHERE pv_name = ?1",
                params![name],
                |r| r.get(0),
            )
            .optional()?;
        Ok(row.flatten())
    }

    /// Return the canonical PV name. If `name` is an alias, returns the target;
    /// otherwise returns the input unchanged. Used by lookup/retrieval paths.
    pub fn canonical_name(&self, name: &str) -> anyhow::Result<String> {
        Ok(self
            .resolve_alias(name)?
            .unwrap_or_else(|| name.to_string()))
    }

    /// List all alias names pointing at a given target PV.
    pub fn aliases_for(&self, target: &str) -> anyhow::Result<Vec<String>> {
        let conn = self.lock_conn()?;
        let mut stmt =
            conn.prepare("SELECT pv_name FROM pv_info WHERE alias_for = ?1 ORDER BY pv_name")?;
        let names = stmt
            .query_map(params![target], |row| row.get(0))?
            .collect::<Result<Vec<String>, _>>()?;
        Ok(names)
    }

    /// All `(alias, target)` pairs in the registry.
    pub fn all_aliases(&self) -> anyhow::Result<Vec<(String, String)>> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT pv_name, alias_for FROM pv_info
             WHERE alias_for IS NOT NULL ORDER BY pv_name",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    /// All PV names including aliases (`getAllExpandedPVNames`).
    pub fn expanded_pv_names(&self) -> anyhow::Result<Vec<String>> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare("SELECT pv_name FROM pv_info ORDER BY pv_name")?;
        let names = stmt
            .query_map([], |row| row.get(0))?
            .collect::<Result<Vec<String>, _>>()?;
        Ok(names)
    }

    /// Get all PV records (for export).
    pub fn all_records(&self) -> anyhow::Result<Vec<PvRecord>> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT pv_name, dbr_type, sample_mode, sample_period, status, element_count,
                    last_timestamp, created_at, updated_at, prec, egu,
                    alias_for, archive_fields, policy_name, protocol
             FROM pv_info ORDER BY pv_name",
        )?;
        let records = stmt
            .query_map([], row_to_record)?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(records)
    }
}

fn row_to_record(row: &rusqlite::Row) -> rusqlite::Result<PvRecord> {
    let pv_name: String = row.get(0)?;
    let dbr_type_i: i32 = row.get(1)?;
    let sample_mode_str: String = row.get(2)?;
    let sample_period: f64 = row.get(3)?;
    let status_str: String = row.get(4)?;
    let element_count: i32 = row.get(5)?;
    let last_ts_str: Option<String> = row.get(6)?;
    let created_str: String = row.get(7)?;
    let updated_str: String = row.get(8)?;
    let prec: Option<String> = row.get(9).unwrap_or(None);
    let egu: Option<String> = row.get(10).unwrap_or(None);
    let alias_for: Option<String> = row.get(11).unwrap_or(None);
    let archive_fields_json: Option<String> = row.get(12).unwrap_or(None);
    let policy_name: Option<String> = row.get(13).unwrap_or(None);
    // Column 14 ("protocol") may be absent on a row written by an
    // older archiver — `unwrap_or(None)` falls back to default Ca.
    let protocol_str: Option<String> = row.get(14).unwrap_or(None);
    let protocol = protocol_str
        .as_deref()
        .and_then(Protocol::parse)
        .unwrap_or_default();

    let last_timestamp = last_ts_str.and_then(|s| {
        DateTime::parse_from_rfc3339(&s)
            .ok()
            .map(|dt| dt.with_timezone(&Utc).into())
    });

    let archive_fields = archive_fields_json
        .as_deref()
        .and_then(|s| serde_json::from_str::<Vec<String>>(s).ok())
        .unwrap_or_default();

    let sample_mode = SampleMode::from_db(&pv_name, &sample_mode_str, sample_period);
    Ok(PvRecord {
        pv_name,
        dbr_type: ArchDbType::from_i32(dbr_type_i).unwrap_or(ArchDbType::ScalarDouble),
        sample_mode,
        status: status_str.parse().unwrap_or(PvStatus::Active),
        element_count,
        last_timestamp,
        created_at: DateTime::parse_from_rfc3339(&created_str)
            .map(|dt| dt.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now()),
        updated_at: DateTime::parse_from_rfc3339(&updated_str)
            .map(|dt| dt.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now()),
        prec,
        egu,
        alias_for,
        archive_fields,
        policy_name,
        protocol,
    })
}

fn row_to_archive_request(row: &rusqlite::Row) -> rusqlite::Result<ArchiveRequest> {
    let pv_name: String = row.get(0)?;
    let mode: String = row.get(1)?;
    let period: f64 = row.get(2)?;
    let explicit: bool = row.get(3)?;
    let protocol: Option<String> = row.get(4)?;
    let requested_at: String = row.get(5)?;
    let mode = SampleMode::from_db(&pv_name, &mode, period);
    Ok(ArchiveRequest {
        sampling: match explicit {
            true => RequestedSampling::Explicit(mode),
            false => RequestedSampling::Fallback(mode),
        },
        protocol: protocol
            .as_deref()
            .and_then(Protocol::parse)
            .map_or(RequestedProtocol::Unnamed, RequestedProtocol::Named),
        requested_at: DateTime::parse_from_rfc3339(&requested_at)
            .map(|dt| dt.with_timezone(&Utc).into())
            .unwrap_or_else(|_| SystemTime::now()),
        pv_name,
    })
}

/// SQLite returns generic `Error` for ALTER TABLE failures. Match on the
/// message because rusqlite doesn't expose a structured "duplicate column"
/// extended-code; the SQLite error string is `duplicate column name: <name>`.
fn is_duplicate_column_error(e: &rusqlite::Error) -> bool {
    matches!(
        e,
        rusqlite::Error::SqliteFailure(_, Some(msg))
            if msg.starts_with("duplicate column name")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// Registering a name ends its kept request and returns it; undoing
    /// the registration keeps it again as it was.
    #[test]
    fn an_undone_registration_keeps_the_request_it_ended() {
        let reg = PvRegistry::in_memory().unwrap();
        let sampling = RequestedSampling::Fallback(SampleMode::Scan { period_secs: 2.0 });
        reg.put_archive_request("PV:Kept", &sampling, Protocol::Pva.into())
            .unwrap();
        let before = reg.archive_requests().unwrap();
        let ended = reg
            .register_pv("PV:Kept", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        assert_eq!(ended.as_ref(), before.first());
        assert!(reg.archive_requests().unwrap().is_empty());

        reg.unregister_pv("PV:Kept", ended.as_ref()).unwrap();
        assert!(reg.get_pv("PV:Kept").unwrap().is_none());
        assert_eq!(reg.archive_requests().unwrap(), before);

        let none = reg
            .register_pv("PV:New", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        assert_eq!(none, None);
    }

    #[test]
    fn a_bare_name_is_archived_over_ca() {
        let (p, name) = parse_pv_with_protocol("PV:A.VAL");
        assert_eq!((p, name), (RequestedProtocol::Unnamed, "PV:A"));
        assert_eq!(p.protocol(), Protocol::Ca);
        let (p, name) = parse_pv_with_protocol("ca://PV:A");
        assert_eq!(name, "PV:A");
        assert_eq!(p.protocol(), Protocol::Ca);
        let (p, name) = parse_pv_with_protocol("pva://PV:A.VAL");
        assert_eq!(name, "PV:A");
        assert_eq!(p.protocol(), Protocol::Pva);
    }

    /// Re-registering an existing PV updates only the columns
    /// register_pv owns; metadata and the committed last_timestamp
    /// survive.
    #[test]
    fn reregister_preserves_columns_register_pv_does_not_own() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv("PV:Re", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        reg.update_metadata("PV:Re", Some("3"), Some("mm")).unwrap();
        let ts = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        reg.batch_update_timestamps(&[("PV:Re", ts)]).unwrap();
        reg.set_status("PV:Re", PvStatus::Paused).unwrap();
        let before = reg.get_pv("PV:Re").unwrap().unwrap();
        assert_eq!(before.last_timestamp, Some(ts), "test premise");

        let scan = SampleMode::Scan { period_secs: 2.0 };
        reg.register_pv("PV:Re", ArchDbType::ScalarDouble, &scan, 1)
            .unwrap();
        let after = reg.get_pv("PV:Re").unwrap().unwrap();
        assert_eq!(after.prec.as_deref(), Some("3"));
        assert_eq!(after.egu.as_deref(), Some("mm"));
        assert_eq!(after.last_timestamp, Some(ts));
        assert_eq!(after.created_at, before.created_at);
        assert_eq!(after.sample_mode, scan);
        assert_eq!(after.status, PvStatus::Active);
    }

    #[test]
    fn update_last_timestamp_never_regresses() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv(
            "PV:Single",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
        let newer = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_100);
        let older = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        reg.update_last_timestamp("PV:Single", newer).unwrap();
        reg.update_last_timestamp("PV:Single", older).unwrap();
        assert_eq!(
            reg.get_pv("PV:Single").unwrap().unwrap().last_timestamp,
            Some(newer),
            "single-PV update must obey the same monotonic rule as the batch"
        );
    }

    #[test]
    fn a_scan_period_without_a_timer_is_never_stored() {
        let reg = PvRegistry::in_memory().unwrap();
        for period_secs in [f64::INFINITY, f64::NAN, 0.0, -1.0, 0.05, 2e19] {
            let mode = SampleMode::Scan { period_secs };
            assert!(
                reg.register_pv("PV:Scan", ArchDbType::ScalarDouble, &mode, 1)
                    .is_err(),
                "{period_secs}"
            );
        }
        assert!(reg.get_pv("PV:Scan").unwrap().is_none());
        assert!(SampleMode::scan(f64::INFINITY).is_err());
        assert!(SampleMode::scan(f64::NAN).is_err());
        assert!(SampleMode::scan(2e19).is_err());
        assert_eq!(
            SampleMode::scan(-1.0).unwrap(),
            SampleMode::Scan {
                period_secs: MIN_SCAN_PERIOD_SECS
            }
        );
        reg.register_pv("PV:Scan", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        assert!(
            reg.update_sample_mode("PV:Scan", &SampleMode::Scan { period_secs: 0.0 })
                .is_err()
        );
        assert_eq!(
            reg.get_pv("PV:Scan").unwrap().unwrap().sample_mode,
            SampleMode::Monitor
        );
    }

    /// An import keeps what a name is: it does not make a PV an alias,
    /// or an alias a PV.
    #[test]
    fn an_import_keeps_a_names_kind() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv("REAL:PV", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        reg.register_pv(
            "OTHER:PV",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
        reg.add_alias("OLD:Name", "OTHER:PV").unwrap();
        let import = |pv: &str, alias_for: Option<&str>| {
            reg.import_pv(
                pv,
                ImportOver::Row,
                ArchDbType::ScalarDouble,
                &SampleMode::Monitor,
                1,
                Some(PvStatus::Active),
                None,
                None,
                None,
                alias_for,
                &[],
                None,
                Protocol::Ca,
            )
        };
        assert!(import("REAL:PV", Some("OTHER:PV")).is_err());
        assert!(reg.get_pv("REAL:PV").unwrap().unwrap().alias_for.is_none());
        assert!(import("OLD:Name", None).is_err());
        assert_eq!(
            reg.get_pv("OLD:Name").unwrap().unwrap().status,
            PvStatus::Alias
        );
        assert!(import("REAL:PV", None).unwrap());
    }

    /// A kept archive request reads back as made, keeps the time it was
    /// first made, and is gone once removed.
    #[test]
    fn an_archive_request_is_kept_until_removed() {
        let reg = PvRegistry::in_memory().unwrap();
        let scan = RequestedSampling::Explicit(SampleMode::scan(2.0).unwrap());
        let first = reg
            .put_archive_request("PV:Late", &scan, Protocol::Pva.into())
            .unwrap();
        let again = reg
            .put_archive_request(
                "PV:Late",
                &RequestedSampling::Fallback(SampleMode::Monitor),
                RequestedProtocol::Unnamed,
            )
            .unwrap();
        assert_eq!(again, first);
        reg.put_archive_request(
            "PV:Other",
            &RequestedSampling::Fallback(SampleMode::Monitor),
            RequestedProtocol::Unnamed,
        )
        .unwrap();
        let requests = reg.archive_requests().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].pv_name, "PV:Late");
        assert_eq!(requests[0].sampling, scan);
        assert_eq!(requests[0].protocol, Protocol::Pva.into());
        assert_eq!(requests[1].protocol, RequestedProtocol::Unnamed);
        reg.remove_archive_request("PV:Late").unwrap();
        assert_eq!(reg.archive_requests().unwrap().len(), 1);
    }

    /// Every way a name gets a row ends the request kept for it, and says
    /// so, so the request cannot outlive a PV registered and removed
    /// meanwhile.
    #[test]
    fn a_row_for_the_name_ends_its_archive_request() {
        let reg = PvRegistry::in_memory().unwrap();
        let told = std::sync::Arc::new(Mutex::new(Vec::new()));
        reg.on_archive_request_ended({
            let told = told.clone();
            move |pv| told.lock().unwrap().push(pv.to_string())
        });
        let request = |pv: &str| {
            reg.put_archive_request(
                pv,
                &RequestedSampling::Fallback(SampleMode::Monitor),
                RequestedProtocol::Unnamed,
            )
            .unwrap();
        };
        let monitor = SampleMode::Monitor;
        request("REQ:Registered");
        reg.register_pv("REQ:Registered", ArchDbType::ScalarDouble, &monitor, 1)
            .unwrap();
        assert!(!reg.has_archive_request("REQ:Registered").unwrap());

        request("REQ:Imported");
        let imported = reg
            .import_pv(
                "REQ:Imported",
                ImportOver::Nothing,
                ArchDbType::ScalarDouble,
                &monitor,
                1,
                None,
                None,
                None,
                None,
                None,
                &[],
                None,
                Protocol::Ca,
            )
            .unwrap();
        assert!(imported);
        assert!(!reg.has_archive_request("REQ:Imported").unwrap());

        request("REQ:Alias");
        reg.add_alias("REQ:Alias", "REQ:Registered").unwrap();
        assert!(!reg.has_archive_request("REQ:Alias").unwrap());

        request("REQ:Other");
        assert!(reg.has_archive_request("REQ:Other").unwrap());
        reg.register_pv("REQ:Unrequested", ArchDbType::ScalarDouble, &monitor, 1)
            .unwrap();
        assert_eq!(
            *told.lock().unwrap(),
            ["REQ:Registered", "REQ:Imported", "REQ:Alias"]
        );
    }

    /// An alias row always has the status every other-status query
    /// leaves out, and only an alias row has it.
    #[test]
    fn an_imported_alias_has_the_alias_status() {
        let reg = PvRegistry::in_memory().unwrap();
        let import = |pv: &str, status, alias_for| {
            reg.import_pv(
                pv,
                ImportOver::Nothing,
                ArchDbType::ScalarDouble,
                &SampleMode::Monitor,
                1,
                Some(status),
                None,
                None,
                None,
                alias_for,
                &[],
                None,
                Protocol::Ca,
            )
        };
        assert!(import("PV:Real", PvStatus::Active, None).unwrap());
        assert!(import("PV:Alias", PvStatus::Active, Some("PV:Real")).unwrap());
        assert_eq!(
            reg.get_pv("PV:Alias").unwrap().unwrap().status,
            PvStatus::Alias
        );
        assert!(import("PV:Lone", PvStatus::Alias, None).is_err());
        assert!(reg.get_pv("PV:Lone").unwrap().is_none());
    }

    /// An older build stored any period; a row read back holds one a scan
    /// timer can run, or none.
    #[test]
    fn a_stored_scan_period_is_read_by_the_rule_it_is_written_by() {
        let reg = PvRegistry::in_memory().unwrap();
        let mode = SampleMode::Scan { period_secs: 1.0 };
        reg.register_pv("PV:Scan", ArchDbType::ScalarDouble, &mode, 1)
            .unwrap();
        for (stored, read) in [
            (0.0, SampleMode::scan(MIN_SCAN_PERIOD_SECS).unwrap()),
            (-1.0, SampleMode::scan(MIN_SCAN_PERIOD_SECS).unwrap()),
            (f64::INFINITY, SampleMode::Monitor),
            (2e19, SampleMode::Monitor),
        ] {
            reg.lock_conn()
                .unwrap()
                .execute(
                    "UPDATE pv_info SET sample_period = ?1 WHERE pv_name = 'PV:Scan'",
                    [stored],
                )
                .unwrap();
            let got = reg.get_pv("PV:Scan").unwrap().unwrap().sample_mode;
            assert_eq!(got, read, "{stored}");
            let _ = got.scan_period();
        }
    }

    #[test]
    fn a_pv_sharing_another_pvs_storage_key_is_refused() {
        let reg = PvRegistry::in_memory().unwrap();
        let register =
            |pv: &str| reg.register_pv(pv, ArchDbType::ScalarDouble, &SampleMode::Monitor, 1);
        let import = |pv: &str, over, alias_for: Option<&str>| {
            reg.import_pv(
                pv,
                over,
                ArchDbType::ScalarDouble,
                &SampleMode::Monitor,
                1,
                Some(PvStatus::Paused),
                None,
                None,
                None,
                alias_for,
                &[],
                None,
                Protocol::Ca,
            )
        };
        register("A:B-C").unwrap();
        for clash in ["A-B:C", "A:B:C", "A-B-C", "A--B-C"] {
            assert!(register(clash).is_err(), "{clash}");
            assert!(import(clash, ImportOver::Nothing, None).is_err(), "{clash}");
            assert!(reg.get_pv(clash).unwrap().is_none(), "{clash}");
        }
        register("A:B-C").unwrap();
        assert!(import("A:B-C", ImportOver::Row, None).unwrap());
        register("AB:C").unwrap();
        assert!(import("A-B-C", ImportOver::Nothing, Some("A:B-C")).unwrap());
    }

    #[test]
    fn invalid_pv_names_rejected() {
        // path traversal
        assert!(!is_valid_pv_name("../etc/passwd"));
        assert!(!is_valid_pv_name("foo/../bar"));
        assert!(!is_valid_pv_name("foo:..:bar"));
        assert!(!is_valid_pv_name("foo/./bar"));
        assert!(!is_valid_pv_name("foo-..-bar"));
        assert!(!is_valid_pv_name("foo:.-bar"));
        // absolute paths via leading separator (round-10: leading ':'
        // becomes '/' after pv_name_to_key and escapes the storage root)
        assert!(!is_valid_pv_name("/etc/passwd"));
        assert!(!is_valid_pv_name(":SIM:foo"));
        assert!(!is_valid_pv_name(":foo"));
        // empty segments (collapse oddly when split on / or :)
        assert!(!is_valid_pv_name("foo::bar"));
        assert!(!is_valid_pv_name("foo//bar"));
        assert!(!is_valid_pv_name("foo:"));
        assert!(!is_valid_pv_name("foo/"));
        // `/` is the on-disk form of `:`; a name containing it would
        // alias another PV's files.
        assert!(!is_valid_pv_name("RING/DCCT"));
        assert!(!is_valid_pv_name("A/B:C"));
        // shell metacharacters
        assert!(!is_valid_pv_name("foo;rm -rf /"));
        assert!(!is_valid_pv_name("foo|bar"));
        assert!(!is_valid_pv_name("foo`x`"));
        assert!(!is_valid_pv_name("foo$BAR"));
        assert!(!is_valid_pv_name("foo bar"));
        assert!(!is_valid_pv_name("foo\nbar"));
        // edge inputs
        assert!(!is_valid_pv_name(""));
        assert!(!is_valid_pv_name(".hidden"));
        assert!(!is_valid_pv_name("-leading-dash"));
        assert!(!is_valid_pv_name(&"x".repeat(257)));
    }

    #[test]
    fn valid_pv_names_accepted() {
        // typical EPICS site naming conventions
        assert!(is_valid_pv_name("SIM:Sine"));
        assert!(is_valid_pv_name("XF:31IDA-OP{Tbl-Ax:X1}Mtr"));
        assert!(is_valid_pv_name("ACC1-001-RFCAV-01:V<x>"));
        assert!(is_valid_pv_name("PV.HIHI"));
        assert!(is_valid_pv_name("BL_X+Y"));
        assert!(is_valid_pv_name("a"));
        assert!(is_valid_pv_name(&"x".repeat(256)));
    }

    #[test]
    fn strip_field_suffix_basics() {
        assert_eq!(strip_field_suffix("BASE.HIHI"), Some("BASE"));
        assert_eq!(strip_field_suffix("BASE.LOLO"), Some("BASE"));
        assert_eq!(strip_field_suffix("FOO.BAR_99"), Some("FOO"));
        // no suffix
        assert_eq!(strip_field_suffix("BASE"), None);
        // lowercase / mixed-case rejected (not a standard EPICS field)
        assert_eq!(strip_field_suffix("BASE.hihi"), None);
        assert_eq!(strip_field_suffix("BASE.Hihi"), None);
        // empty parts
        assert_eq!(strip_field_suffix(".HIHI"), None);
        assert_eq!(strip_field_suffix("BASE."), None);
    }

    #[test]
    fn test_register_and_get() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv(
            "SIM:Sine",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();

        let record = reg.get_pv("SIM:Sine").unwrap().unwrap();
        assert_eq!(record.pv_name, "SIM:Sine");
        assert_eq!(record.dbr_type, ArchDbType::ScalarDouble);
        assert_eq!(record.status, PvStatus::Active);
    }

    #[test]
    fn test_status_transitions() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv(
            "SIM:Test",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();

        reg.set_status("SIM:Test", PvStatus::Paused).unwrap();
        let r = reg.get_pv("SIM:Test").unwrap().unwrap();
        assert_eq!(r.status, PvStatus::Paused);

        reg.set_status("SIM:Test", PvStatus::Active).unwrap();
        let r = reg.get_pv("SIM:Test").unwrap().unwrap();
        assert_eq!(r.status, PvStatus::Active);
    }

    #[test]
    fn test_pattern_matching() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv(
            "SIM:Sine",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
        reg.register_pv(
            "SIM:Cosine",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
        reg.register_pv(
            "EXP:BL1:run:active",
            ArchDbType::ScalarEnum,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
        reg.register_pv(
            "EXP:BL1:motor:th:readback",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();

        let sim = reg.matching_pvs("SIM:*").unwrap();
        assert_eq!(sim.len(), 2);

        let exp = reg.matching_pvs("EXP:BL1:*").unwrap();
        assert_eq!(exp.len(), 2);

        let motor = reg.matching_pvs("EXP:*:motor:*").unwrap();
        assert_eq!(motor.len(), 1);
    }

    #[test]
    fn test_count_and_list() {
        let reg = PvRegistry::in_memory().unwrap();
        for i in 0..100 {
            reg.register_pv(
                &format!("PV:Test:{i:04}"),
                ArchDbType::ScalarDouble,
                &SampleMode::Monitor,
                1,
            )
            .unwrap();
        }

        assert_eq!(reg.count(None).unwrap(), 100);
        assert_eq!(reg.count(Some(PvStatus::Active)).unwrap(), 100);

        let names = reg.all_pv_names().unwrap();
        assert_eq!(names.len(), 100);
    }

    #[test]
    fn test_remove_pv() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv(
            "SIM:Gone",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
        assert!(reg.get_pv("SIM:Gone").unwrap().is_some());

        reg.remove_pv("SIM:Gone").unwrap();
        assert!(reg.get_pv("SIM:Gone").unwrap().is_none());
    }

    #[test]
    fn test_batch_update_timestamps() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv("PV:A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        reg.register_pv("PV:B", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();

        let now = SystemTime::now();
        reg.batch_update_timestamps(&[("PV:A", now), ("PV:B", now)])
            .unwrap();

        let a = reg.get_pv("PV:A").unwrap().unwrap();
        assert!(a.last_timestamp.is_some());
    }

    #[test]
    fn batch_update_timestamps_is_monotonic() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv("PV:Mono", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();

        // Whole-second instants so the rfc3339 round-trip is exact.
        let t2 = SystemTime::UNIX_EPOCH + Duration::from_secs(2_000_000);
        let t1 = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000); // older
        let t3 = SystemTime::UNIX_EPOCH + Duration::from_secs(3_000_000); // newer

        reg.batch_update_timestamps(&[("PV:Mono", t2)]).unwrap();
        assert_eq!(
            reg.get_pv("PV:Mono").unwrap().unwrap().last_timestamp,
            Some(t2)
        );

        // An older (stale/out-of-order) commit must be dropped.
        reg.batch_update_timestamps(&[("PV:Mono", t1)]).unwrap();
        assert_eq!(
            reg.get_pv("PV:Mono").unwrap().unwrap().last_timestamp,
            Some(t2),
            "older timestamp must not regress last_timestamp"
        );

        // A newer commit advances it.
        reg.batch_update_timestamps(&[("PV:Mono", t3)]).unwrap();
        assert_eq!(
            reg.get_pv("PV:Mono").unwrap().unwrap().last_timestamp,
            Some(t3),
            "newer timestamp must advance last_timestamp"
        );
    }

    #[test]
    fn test_recently_added_pvs() {
        let reg = PvRegistry::in_memory().unwrap();
        let before = SystemTime::now() - Duration::from_secs(1);
        reg.register_pv("PV:New", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();

        let recent = reg.recently_added_pvs(before).unwrap();
        assert_eq!(recent.len(), 1);
        assert_eq!(recent[0].pv_name, "PV:New");

        let future = SystemTime::now() + Duration::from_secs(3600);
        let none = reg.recently_added_pvs(future).unwrap();
        assert!(none.is_empty());
    }

    #[test]
    fn test_recently_modified_pvs() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv("PV:Mod", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        let before = SystemTime::now() - Duration::from_secs(1);

        // Modify status to update updated_at.
        reg.set_status("PV:Mod", PvStatus::Paused).unwrap();

        let recent = reg.recently_modified_pvs(before).unwrap();
        assert!(recent.iter().any(|r| r.pv_name == "PV:Mod"));
    }

    #[test]
    fn test_update_sample_mode() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv("PV:Mode", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();

        let new_mode = SampleMode::Scan { period_secs: 5.0 };
        assert!(reg.update_sample_mode("PV:Mode", &new_mode).unwrap());

        let r = reg.get_pv("PV:Mode").unwrap().unwrap();
        assert_eq!(r.sample_mode, SampleMode::Scan { period_secs: 5.0 });
    }

    #[test]
    fn test_archive_fields_roundtrip() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv(
            "PV:Fields",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();

        // Default is empty.
        let r = reg.get_pv("PV:Fields").unwrap().unwrap();
        assert!(r.archive_fields.is_empty());

        // Set and read back.
        let fields = vec!["HIHI".to_string(), "LOLO".to_string(), "EGU".to_string()];
        assert!(reg.update_archive_fields("PV:Fields", &fields).unwrap());
        let r = reg.get_pv("PV:Fields").unwrap().unwrap();
        assert_eq!(r.archive_fields, fields);

        // Clearing with [] removes the JSON entry.
        assert!(reg.update_archive_fields("PV:Fields", &[]).unwrap());
        let r = reg.get_pv("PV:Fields").unwrap().unwrap();
        assert!(r.archive_fields.is_empty());
    }

    #[test]
    fn test_policy_name_roundtrip() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv("PV:Pol", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();

        let r = reg.get_pv("PV:Pol").unwrap().unwrap();
        assert!(r.policy_name.is_none());

        assert!(reg.update_policy_name("PV:Pol", Some("fast")).unwrap());
        let r = reg.get_pv("PV:Pol").unwrap().unwrap();
        assert_eq!(r.policy_name.as_deref(), Some("fast"));

        assert!(reg.update_policy_name("PV:Pol", None).unwrap());
        let r = reg.get_pv("PV:Pol").unwrap().unwrap();
        assert!(r.policy_name.is_none());
    }

    /// An import with no status leaves an existing row's own and starts
    /// a new row paused; one with a status sets it.
    #[test]
    fn an_import_without_a_status_keeps_the_rows() {
        let reg = PvRegistry::in_memory().unwrap();
        let import = |pv: &str, over, status: Option<PvStatus>| {
            let written = reg
                .import_pv(
                    pv,
                    over,
                    ArchDbType::ScalarDouble,
                    &SampleMode::Monitor,
                    1,
                    status,
                    None,
                    None,
                    None,
                    None,
                    &[],
                    None,
                    Protocol::Ca,
                )
                .unwrap();
            assert!(written);
            reg.get_pv(pv).unwrap().unwrap().status
        };
        reg.register_pv("PV:Kept", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        let registered = reg.get_pv("PV:Kept").unwrap().unwrap().status;
        assert_eq!(import("PV:Kept", ImportOver::Row, None), registered);
        assert_eq!(
            import("PV:New", ImportOver::Nothing, None),
            PvStatus::Paused
        );
        assert_eq!(
            import("PV:Kept", ImportOver::Row, Some(PvStatus::Inactive)),
            PvStatus::Inactive
        );
    }

    #[test]
    fn test_import_pv_with_alias_and_fields() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv("PV:Real", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        let fields = vec!["HIHI".to_string(), "LOLO".to_string()];
        reg.import_pv(
            "PV:Aliased",
            ImportOver::Nothing,
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
            Some(PvStatus::Active),
            None,
            Some("3"),
            Some("mA"),
            Some("PV:Real"),
            &fields,
            Some("ring"),
            Protocol::Ca,
        )
        .unwrap();

        let r = reg.get_pv("PV:Aliased").unwrap().unwrap();
        assert_eq!(r.alias_for.as_deref(), Some("PV:Real"));
        assert_eq!(r.archive_fields, fields);
        assert_eq!(r.policy_name.as_deref(), Some("ring"));
        assert_eq!(r.prec.as_deref(), Some("3"));
        assert_eq!(r.egu.as_deref(), Some("mA"));
    }

    /// An import writes only over the row it was told of: a new row not
    /// over one made meanwhile, nor a row back where it was removed.
    #[test]
    fn import_pv_writes_only_over_the_row_it_expects() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv("PV:Real", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        reg.add_alias("PV:Taken", "PV:Real").unwrap();
        let import = |pv: &str, over| {
            reg.import_pv(
                pv,
                over,
                ArchDbType::ScalarDouble,
                &SampleMode::Monitor,
                1,
                None,
                None,
                Some("7"),
                None,
                None,
                &[],
                None,
                Protocol::Ca,
            )
            .unwrap()
        };
        assert!(!import("PV:Taken", ImportOver::Nothing));
        let taken = reg.get_pv("PV:Taken").unwrap().unwrap();
        assert_eq!(taken.alias_for.as_deref(), Some("PV:Real"));
        assert!(!import("PV:Gone", ImportOver::Row));
        assert!(reg.get_pv("PV:Gone").unwrap().is_none());
        assert!(!import("PV:Real", ImportOver::Nothing));
        assert!(reg.get_pv("PV:Real").unwrap().unwrap().prec.is_none());
        assert!(import("PV:Real", ImportOver::Row));
        assert_eq!(
            reg.get_pv("PV:Real").unwrap().unwrap().prec.as_deref(),
            Some("7")
        );
    }

    /// An imported alias names a PV here, not one elsewhere or an alias.
    #[test]
    fn import_pv_refuses_an_alias_of_no_pv_here() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv("PV:Real", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        reg.add_alias("PV:Alias", "PV:Real").unwrap();
        let import = |target| {
            reg.import_pv(
                "PV:New",
                ImportOver::Nothing,
                ArchDbType::ScalarDouble,
                &SampleMode::Monitor,
                1,
                None,
                None,
                None,
                None,
                Some(target),
                &[],
                None,
                Protocol::Ca,
            )
        };
        assert!(import("PV:Elsewhere").is_err());
        assert!(import("PV:Alias").is_err());
        assert!(reg.get_pv("PV:New").unwrap().is_none());
        assert!(import("PV:Real").unwrap());
    }

    /// An import owns the metadata columns only: the committed
    /// last_timestamp of an archived PV survives putPVTypeInfo and
    /// changeTypeForPV.
    #[test]
    fn import_pv_keeps_the_committed_last_timestamp() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv(
            "PV:Imported",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
        let ts = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        reg.update_last_timestamp("PV:Imported", ts).unwrap();

        reg.import_pv(
            "PV:Imported",
            ImportOver::Row,
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
            Some(PvStatus::Paused),
            None,
            Some("0"),
            None,
            None,
            &[],
            None,
            Protocol::Ca,
        )
        .unwrap();
        assert!(reg.retype_pv("PV:Imported", ArchDbType::ScalarInt).unwrap());

        let r = reg.get_pv("PV:Imported").unwrap().unwrap();
        assert_eq!(r.last_timestamp, Some(ts));
        assert_eq!(r.dbr_type, ArchDbType::ScalarInt);
        assert_eq!(r.status, PvStatus::Paused);
        assert_eq!(r.prec.as_deref(), Some("0"));
    }

    /// Only changeTypeForPV, which converts the stored partitions, changes
    /// a PV's type: an import of another type, or of another element
    /// count that makes a waveform of a scalar, is refused.
    #[test]
    fn import_pv_refuses_to_change_a_stored_type() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv(
            "PV:Typed",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
        let import = |dbr_type, element_count| {
            reg.import_pv(
                "PV:Typed",
                ImportOver::Row,
                dbr_type,
                &SampleMode::Monitor,
                element_count,
                Some(PvStatus::Paused),
                None,
                None,
                None,
                None,
                &[],
                None,
                Protocol::Ca,
            )
        };
        assert!(import(ArchDbType::ScalarInt, 1).is_err());
        assert!(import(ArchDbType::ScalarDouble, 4).is_err());
        assert_eq!(
            reg.get_pv("PV:Typed").unwrap().unwrap().dbr_type,
            ArchDbType::ScalarDouble
        );
        import(ArchDbType::ScalarDouble, 1).unwrap();
    }

    #[test]
    fn test_migration_from_old_schema() {
        // Build a connection with the v0.1.4 schema (no alias/archive_fields/policy)
        // to verify ALTER TABLE migrations succeed and old rows decode cleanly.
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE pv_info (
                pv_name        TEXT PRIMARY KEY NOT NULL,
                dbr_type       INTEGER NOT NULL,
                sample_mode    TEXT NOT NULL DEFAULT 'monitor',
                sample_period  REAL NOT NULL DEFAULT 0.0,
                status         TEXT NOT NULL DEFAULT 'active',
                element_count  INTEGER NOT NULL DEFAULT 1,
                last_timestamp TEXT,
                created_at     TEXT NOT NULL,
                updated_at     TEXT NOT NULL,
                prec           TEXT,
                egu            TEXT
            );",
        )
        .unwrap();
        let now = Utc::now().to_rfc3339();
        conn.execute(
            "INSERT INTO pv_info
             (pv_name, dbr_type, sample_mode, sample_period, status, element_count,
              created_at, updated_at, prec, egu)
             VALUES (?1, ?2, 'monitor', 0.0, 'active', 1, ?3, ?3, NULL, NULL)",
            params!["PV:Legacy", ArchDbType::ScalarDouble as i32, now],
        )
        .unwrap();

        let reg = PvRegistry {
            conn: Mutex::new(conn),
            request_ended: RwLock::new(None),
        };
        // Re-running init_schema should add the new columns without dropping data.
        reg.init_schema().unwrap();

        let r = reg.get_pv("PV:Legacy").unwrap().unwrap();
        assert_eq!(r.pv_name, "PV:Legacy");
        assert!(r.alias_for.is_none());
        assert!(r.archive_fields.is_empty());
        assert!(r.policy_name.is_none());

        // New writes work too.
        assert!(
            reg.update_archive_fields("PV:Legacy", &["HIHI".to_string()])
                .unwrap()
        );
        let r = reg.get_pv("PV:Legacy").unwrap().unwrap();
        assert_eq!(r.archive_fields, vec!["HIHI".to_string()]);
    }

    #[test]
    fn test_aliases_basic() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv(
            "RING:Current",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();

        // Add an alias and verify resolution.
        reg.add_alias("DEV:Current", "RING:Current").unwrap();
        assert_eq!(
            reg.resolve_alias("DEV:Current").unwrap().as_deref(),
            Some("RING:Current"),
        );
        assert!(reg.resolve_alias("RING:Current").unwrap().is_none()); // real PV
        assert!(reg.resolve_alias("Nonexistent").unwrap().is_none());

        assert_eq!(reg.canonical_name("DEV:Current").unwrap(), "RING:Current");
        assert_eq!(reg.canonical_name("RING:Current").unwrap(), "RING:Current");

        // Aliases for / all aliases.
        assert_eq!(
            reg.aliases_for("RING:Current").unwrap(),
            vec!["DEV:Current".to_string()],
        );
        assert_eq!(
            reg.all_aliases().unwrap(),
            vec![("DEV:Current".to_string(), "RING:Current".to_string())],
        );

        // Expanded names contains both real and alias.
        let expanded = reg.expanded_pv_names().unwrap();
        assert!(expanded.contains(&"RING:Current".to_string()));
        assert!(expanded.contains(&"DEV:Current".to_string()));

        // Idempotent re-add.
        reg.add_alias("DEV:Current", "RING:Current").unwrap();
        assert_eq!(reg.aliases_for("RING:Current").unwrap().len(), 1);

        // Remove alias.
        assert!(reg.remove_alias("DEV:Current").unwrap());
        assert!(reg.resolve_alias("DEV:Current").unwrap().is_none());
        assert!(!reg.remove_alias("DEV:Current").unwrap()); // already gone
    }

    #[test]
    fn test_alias_conflicts() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv("PV:A", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        reg.register_pv("PV:B", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();

        // Cannot alias to nonexistent target.
        assert!(reg.add_alias("Alias:X", "Nonexistent").is_err());

        // Cannot self-alias.
        assert!(reg.add_alias("PV:A", "PV:A").is_err());

        // Alias name conflicts with existing real PV.
        assert!(reg.add_alias("PV:B", "PV:A").is_err());

        // Alias of alias not allowed.
        reg.add_alias("Alias:A", "PV:A").unwrap();
        assert!(reg.add_alias("Alias:Two", "Alias:A").is_err());

        // remove_alias does NOT delete real PVs.
        assert!(!reg.remove_alias("PV:A").unwrap());
        assert!(reg.get_pv("PV:A").unwrap().is_some());
    }

    #[test]
    fn register_pv_refuses_a_type_change() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv(
            "PV:Typed",
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
        )
        .unwrap();
        let err = reg
            .register_pv("PV:Typed", ArchDbType::ScalarInt, &SampleMode::Monitor, 1)
            .unwrap_err();
        assert!(err.to_string().contains("changeTypeForPV"), "{err}");
        assert_eq!(
            reg.get_pv("PV:Typed").unwrap().unwrap().dbr_type,
            ArchDbType::ScalarDouble
        );
        // Same type: the mode may still be re-registered.
        reg.register_pv(
            "PV:Typed",
            ArchDbType::ScalarDouble,
            &SampleMode::Scan { period_secs: 2.0 },
            1,
        )
        .unwrap();
        // A scalar channel that comes back as an array is a type
        // change too: its samples would be waveforms.
        let err = reg
            .register_pv(
                "PV:Typed",
                ArchDbType::ScalarDouble,
                &SampleMode::Monitor,
                4,
            )
            .unwrap_err();
        assert!(err.to_string().contains("WaveformDouble"), "{err}");
        // An array PV may change length within the waveform form.
        reg.register_pv("PV:Arr", ArchDbType::ScalarDouble, &SampleMode::Monitor, 4)
            .unwrap();
        reg.register_pv("PV:Arr", ArchDbType::ScalarDouble, &SampleMode::Monitor, 8)
            .unwrap();
        let rec = reg.get_pv("PV:Arr").unwrap().unwrap();
        assert_eq!(rec.dbr_type, ArchDbType::WaveformDouble);
        assert_eq!(rec.element_count, 8);
    }

    #[test]
    fn register_pv_refuses_an_alias_name() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv("PV:Real", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        reg.add_alias("PV:Alias", "PV:Real").unwrap();

        let err = reg
            .register_pv(
                "PV:Alias",
                ArchDbType::ScalarDouble,
                &SampleMode::Monitor,
                1,
            )
            .unwrap_err();
        assert!(err.to_string().contains("alias for 'PV:Real'"), "{err}");

        // The alias row is untouched: still routed, still absent from
        // the restore query.
        assert_eq!(
            reg.resolve_alias("PV:Alias").unwrap().as_deref(),
            Some("PV:Real")
        );
        assert!(
            reg.pvs_by_status(PvStatus::Active)
                .unwrap()
                .iter()
                .all(|r| r.pv_name != "PV:Alias")
        );
    }

    #[test]
    fn register_pv_promotes_arrays_to_the_waveform_type() {
        let reg = PvRegistry::in_memory().unwrap();
        reg.register_pv("PV:Wf", ArchDbType::ScalarDouble, &SampleMode::Monitor, 3)
            .unwrap();
        assert_eq!(
            reg.get_pv("PV:Wf").unwrap().unwrap().dbr_type,
            ArchDbType::WaveformDouble
        );
        reg.register_pv("PV:Sc", ArchDbType::ScalarDouble, &SampleMode::Monitor, 1)
            .unwrap();
        assert_eq!(
            reg.get_pv("PV:Sc").unwrap().unwrap().dbr_type,
            ArchDbType::ScalarDouble
        );
        // A re-archive derives the scalar form again; that is the same
        // type after promotion, not a refused type change.
        reg.register_pv("PV:Wf", ArchDbType::ScalarDouble, &SampleMode::Monitor, 3)
            .unwrap();
        // The import writer applies the same rule.
        reg.import_pv(
            "PV:Imp",
            ImportOver::Nothing,
            ArchDbType::ScalarInt,
            &SampleMode::Monitor,
            5,
            Some(PvStatus::Active),
            None,
            None,
            None,
            None,
            &[],
            None,
            Protocol::Ca,
        )
        .unwrap();
        assert_eq!(
            reg.get_pv("PV:Imp").unwrap().unwrap().dbr_type,
            ArchDbType::WaveformInt
        );
    }

    #[test]
    fn open_promotes_legacy_array_rows_to_the_waveform_type() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("registry.db");
        {
            let reg = PvRegistry::open(&path).unwrap();
            let conn = reg.lock_conn().unwrap();
            let now = Utc::now().to_rfc3339();
            conn.execute(
                "INSERT INTO pv_info (pv_name, dbr_type, element_count, created_at, updated_at) \
                 VALUES ('PV:Legacy', ?1, 3, ?2, ?2)",
                params![ArchDbType::ScalarDouble as i32, now],
            )
            .unwrap();
        }
        let reg = PvRegistry::open(&path).unwrap();
        let rec = reg.get_pv("PV:Legacy").unwrap().unwrap();
        assert_eq!(rec.dbr_type, ArchDbType::WaveformDouble);
        assert_eq!(rec.element_count, 3);
    }
}
