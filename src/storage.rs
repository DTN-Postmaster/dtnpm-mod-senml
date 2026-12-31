//! SQLite persistence, dictionary caching and query engine for SenML telemetry.

use anyhow::{Context, Result};
use dtnpm_core::bounded::BoundedVecDeque;
use dtnpm_core::secure_fs::{open_regular_nofollow, warn_if_permissive_mode};
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use super::parser::NormalizedSenmlRecord;
use dtnpm_core::config::DashboardMetricConfig;

/// Default maximum number of historical points returned by a single `get_history` query.
pub const DEFAULT_MAX_HISTORY_POINTS: usize = 10_000;

/// Default maximum number of metrics returned by `list_metrics` and `get_latest_metrics`.
pub const DEFAULT_MAX_METRICS_LIST: usize = 4096;

/// Default maximum total rows retained in `telemetry_history` before oldest rows are pruned.
pub const DEFAULT_MAX_HISTORY_ROWS: usize = 100_000;

/// Maximum number of metric dictionary entries retained in the in-memory read-through cache.
const MAX_METRIC_CACHE_ENTRIES: usize = 4096;

/// Maximum configuration file size accepted when hot-persisting SenML dashboard cards (4 MiB).
const MAX_CONFIG_FILE_BYTES: u64 = 4 * 1024 * 1024;

/// Metadata dictionary entry for a known telemetry metric.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MetricEntry {
    pub id: i64,
    pub name: String,
    pub unit: Option<String>,
    pub custom_label: Option<String>,
    pub display_order: Option<i64>,
    pub is_visible: bool,
}

/// Latest known metric point with metadata and values.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LatestMetricEntry {
    pub id: i64,
    pub name: String,
    pub unit: Option<String>,
    pub custom_label: Option<String>,
    pub display_order: Option<i64>,
    pub is_visible: bool,
    pub utc: Option<i64>,
    pub value: Option<f64>,
    pub str_value: Option<String>,
}

/// Open MCT compatible historical telemetry point.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HistoryPoint {
    pub utc: i64,
    pub value: serde_json::Value,
}

/// Real-time telemetry broadcast event payload for SSE.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TelemetryPoint {
    pub id: String,
    pub utc: i64,
    pub value: serde_json::Value,
    pub unit: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
}

/// Cached dictionary metadata for a metric, avoiding per-record `SELECT` queries on cache hits.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CachedMetric {
    id: i64,
    custom_label: Option<String>,
    unit: Option<String>,
}

/// Memory-bounded FIFO read-through cache for `metric_dictionary` rows.
struct BoundedMetricCache {
    map: HashMap<String, CachedMetric>,
    order: BoundedVecDeque<String>,
}

impl BoundedMetricCache {
    fn new(capacity: usize) -> Self {
        Self {
            map: HashMap::new(),
            order: BoundedVecDeque::new(capacity),
        }
    }

    fn get(&self, name: &str) -> Option<&CachedMetric> {
        self.map.get(name)
    }

    #[cfg(test)]
    fn contains_key(&self, name: &str) -> bool {
        self.map.contains_key(name)
    }

    fn insert(&mut self, name: String, entry: CachedMetric) {
        if let Some(existing) = self.map.get_mut(&name) {
            *existing = entry;
            return;
        }
        if let Some(evicted) = self.order.push_back_evicting_oldest(name.clone()) {
            self.map.remove(&evicted);
        }
        self.map.insert(name, entry);
    }

    fn extend<I>(&mut self, entries: I)
    where
        I: IntoIterator<Item = (String, CachedMetric)>,
    {
        for (name, entry) in entries {
            self.insert(name, entry);
        }
    }
}

impl From<&MetricEntry> for CachedMetric {
    fn from(entry: &MetricEntry) -> Self {
        Self {
            id: entry.id,
            custom_label: entry.custom_label.clone(),
            unit: entry.unit.clone(),
        }
    }
}

fn has_non_empty_unit(unit: &Option<String>) -> bool {
    unit.as_deref().is_some_and(|u| !u.is_empty())
}

fn backfill_unit_if_missing(
    tx: &rusqlite::Transaction<'_>,
    id: i64,
    current_unit: &mut Option<String>,
    incoming_unit: Option<&str>,
) -> rusqlite::Result<bool> {
    if !has_non_empty_unit(current_unit)
        && let Some(u) = incoming_unit
        && !u.is_empty()
    {
        tx.execute(
            "UPDATE metric_dictionary SET unit = ?1 WHERE id = ?2 AND (unit IS NULL OR unit = '')",
            params![u, id],
        )?;
        *current_unit = Some(u.to_string());
        return Ok(true);
    }
    Ok(false)
}

fn row_to_cached_metric(row: &rusqlite::Row<'_>) -> rusqlite::Result<CachedMetric> {
    Ok(CachedMetric {
        id: row.get(0)?,
        custom_label: row.get(1)?,
        unit: row.get(2)?,
    })
}

fn row_to_metric_entry(row: &rusqlite::Row<'_>) -> rusqlite::Result<MetricEntry> {
    let is_vis_int: i64 = row.get(5)?;
    Ok(MetricEntry {
        id: row.get(0)?,
        name: row.get(1)?,
        unit: row.get(2)?,
        custom_label: row.get(3)?,
        display_order: row.get(4)?,
        is_visible: is_vis_int != 0,
    })
}

/// SQLite-backed SenML telemetry storage manager.
#[derive(Clone)]
pub struct SenmlStorage {
    conn: Arc<Mutex<Connection>>,
    cache: Arc<RwLock<BoundedMetricCache>>,
    config_path: Arc<RwLock<Option<PathBuf>>>,
    max_history_points: Arc<AtomicUsize>,
    max_metrics_list: Arc<AtomicUsize>,
    max_history_rows: Arc<AtomicUsize>,
}

impl SenmlStorage {
    /// Opens or creates the SQLite database and initializes tables.
    pub fn new(db_path: Option<&Path>, config_path: Option<PathBuf>) -> Result<Self> {
        let conn = match db_path {
            Some(path) => {
                if let Some(parent) = path.parent() {
                    let _ = std::fs::create_dir_all(parent);
                }
                Connection::open(path).with_context(|| {
                    format!("Failed to open SenML database at {}", path.display())
                })?
            }
            None => Connection::open_in_memory()
                .context("Failed to open in-memory SenML SQLite database")?,
        };

        conn.execute_batch(
            r#"
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA foreign_keys = ON;
            "#,
        )
        .context("Failed to set SQLite PRAGMAs for SenML storage")?;

        Self::from_connection(Arc::new(Mutex::new(conn)), config_path)
    }

    /// Initializes SenML tables and cache over a shared SQLite connection.
    pub fn from_connection(
        conn: Arc<Mutex<Connection>>,
        config_path: Option<PathBuf>,
    ) -> Result<Self> {
        let cache = {
            let guard = conn.lock().unwrap_or_else(|p| p.into_inner());
            guard
                .execute_batch(include_str!("../migrations/0001_senml_schema.sql"))
                .context("Failed to create SenML SQLite tables")?;

            let mut cache = BoundedMetricCache::new(MAX_METRIC_CACHE_ENTRIES);
            let mut stmt = guard.prepare(
                "SELECT id, custom_label, unit, name FROM metric_dictionary
                 ORDER BY is_visible DESC, COALESCE(display_order, 999999) ASC, id DESC
                 LIMIT ?1",
            )?;
            let mut rows = stmt.query(params![MAX_METRIC_CACHE_ENTRIES as i64])?;
            while let Some(row) = rows.next()? {
                let entry = row_to_cached_metric(row)?;
                let name: String = row.get(3)?;
                cache.insert(name, entry);
            }
            cache
        };

        Ok(Self {
            conn,
            cache: Arc::new(RwLock::new(cache)),
            config_path: Arc::new(RwLock::new(config_path)),
            max_history_points: Arc::new(AtomicUsize::new(DEFAULT_MAX_HISTORY_POINTS)),
            max_metrics_list: Arc::new(AtomicUsize::new(DEFAULT_MAX_METRICS_LIST)),
            max_history_rows: Arc::new(AtomicUsize::new(DEFAULT_MAX_HISTORY_ROWS)),
        })
    }

    /// Configures the maximum number of history points returned by a single query.
    #[must_use]
    pub fn with_max_history_points(self, limit: usize) -> Self {
        self.set_max_history_points(limit);
        self
    }

    /// Updates the maximum number of history points returned by a single query.
    pub fn set_max_history_points(&self, limit: usize) {
        self.max_history_points
            .store(limit.max(1), Ordering::Relaxed);
    }

    /// Returns the configured maximum number of history points returned by a single query.
    #[must_use]
    pub fn max_history_points(&self) -> usize {
        self.max_history_points.load(Ordering::Relaxed)
    }

    /// Configures the maximum number of metrics returned by list/latest queries.
    #[must_use]
    pub fn with_max_metrics_list(self, limit: usize) -> Self {
        self.set_max_metrics_list(limit);
        self
    }

    /// Updates the maximum number of metrics returned by list/latest queries.
    pub fn set_max_metrics_list(&self, limit: usize) {
        self.max_metrics_list.store(limit.max(1), Ordering::Relaxed);
    }

    /// Returns the configured maximum number of metrics returned by list/latest queries.
    #[must_use]
    pub fn max_metrics_list(&self) -> usize {
        self.max_metrics_list.load(Ordering::Relaxed)
    }

    /// Configures the maximum total rows retained in `telemetry_history`.
    #[must_use]
    pub fn with_max_history_rows(self, limit: usize) -> Self {
        self.set_max_history_rows(limit);
        self
    }

    /// Updates the maximum total rows retained in `telemetry_history`.
    pub fn set_max_history_rows(&self, limit: usize) {
        self.max_history_rows.store(limit.max(1), Ordering::Relaxed);
    }

    /// Returns the configured maximum total rows retained in `telemetry_history`.
    #[must_use]
    pub fn max_history_rows(&self) -> usize {
        self.max_history_rows.load(Ordering::Relaxed)
    }

    /// Sets or updates the config file path for synchronization.
    pub fn set_config_path(&self, path: PathBuf) {
        if let Ok(mut p) = self.config_path.write() {
            *p = Some(path);
        }
    }

    fn lock_conn(&self) -> std::sync::MutexGuard<'_, Connection> {
        self.conn.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn read_cache(&self) -> std::sync::RwLockReadGuard<'_, BoundedMetricCache> {
        self.cache.read().unwrap_or_else(|p| p.into_inner())
    }

    fn write_cache(&self) -> std::sync::RwLockWriteGuard<'_, BoundedMetricCache> {
        self.cache.write().unwrap_or_else(|p| p.into_inner())
    }

    fn read_config_path(&self) -> std::sync::RwLockReadGuard<'_, Option<PathBuf>> {
        self.config_path.read().unwrap_or_else(|p| p.into_inner())
    }

    /// Synchronizes initial configured dashboard metrics from YAML.
    pub fn sync_initial_config(&self, metrics: &[DashboardMetricConfig]) -> Result<()> {
        if metrics.is_empty() {
            return Ok(());
        }

        let mut conn = self.lock_conn();
        let tx = conn.transaction()?;
        let mut staged_cache = Vec::with_capacity(metrics.len());

        for (idx, m) in metrics.iter().enumerate() {
            let order = (idx + 1) as i64;
            tx.execute(
                r#"
                INSERT INTO metric_dictionary (name, custom_label, display_order, is_visible)
                VALUES (?1, ?2, ?3, 1)
                ON CONFLICT(name) DO UPDATE SET
                    custom_label = COALESCE(?2, custom_label),
                    display_order = ?3,
                    is_visible = 1;
                "#,
                params![m.name, m.label, order],
            )?;

            let cached = tx.query_row(
                "SELECT id, custom_label, unit FROM metric_dictionary WHERE name = ?1",
                params![m.name],
                row_to_cached_metric,
            )?;
            staged_cache.push((m.name.clone(), cached));
        }

        tx.commit()?;
        self.write_cache().extend(staged_cache);

        Ok(())
    }

    /// Ingests a batch of normalized SenML records atomically in a single transaction.
    /// Returns the inserted telemetry points for real-time SSE broadcasting.
    pub fn insert_records(&self, records: &[NormalizedSenmlRecord]) -> Result<Vec<TelemetryPoint>> {
        if records.is_empty() {
            return Ok(Vec::new());
        }

        let now_ms = (time::OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000) as i64;
        let mut conn = self.lock_conn();
        let tx = conn.transaction()?;

        let mut staged_cache: HashMap<String, CachedMetric> = HashMap::new();
        let mut points_to_broadcast = Vec::with_capacity(records.len());

        {
            let cache = self.read_cache();
            let mut history_stmt = tx.prepare_cached(
                r#"
                INSERT INTO telemetry_history (metric_id, timestamp, value, str_value, ingest_time)
                VALUES (?1, ?2, ?3, ?4, ?5)
                ON CONFLICT(metric_id, timestamp) DO UPDATE SET
                    value = excluded.value,
                    str_value = excluded.str_value,
                    ingest_time = excluded.ingest_time;
                "#,
            )?;

            for record in records {
                // 1. Resolve or insert metric metadata via staged/in-memory cache & dictionary
                let (metric_id, label, unit) = if let Some(existing) = staged_cache
                    .get(&record.name)
                    .or_else(|| cache.get(&record.name))
                {
                    if !has_non_empty_unit(&existing.unit)
                        && let Some(u) = record.unit.as_deref()
                        && !u.is_empty()
                    {
                        let mut updated = existing.clone();
                        backfill_unit_if_missing(&tx, updated.id, &mut updated.unit, Some(u))?;
                        let id = updated.id;
                        let label = updated.custom_label.clone();
                        let unit = updated.unit.clone();
                        staged_cache.insert(record.name.clone(), updated);
                        (id, label, unit)
                    } else {
                        let unit = record.unit.clone().or_else(|| existing.unit.clone());
                        (existing.id, existing.custom_label.clone(), unit)
                    }
                } else {
                    // Insert new discovered metric (hidden from dashboard by default)
                    tx.execute(
                        "INSERT OR IGNORE INTO metric_dictionary (name, unit, is_visible) VALUES (?1, ?2, 0)",
                        params![record.name, record.unit],
                    )?;
                    let mut new_entry = tx.query_row(
                        "SELECT id, custom_label, unit FROM metric_dictionary WHERE name = ?1",
                        params![record.name],
                        row_to_cached_metric,
                    )?;
                    backfill_unit_if_missing(
                        &tx,
                        new_entry.id,
                        &mut new_entry.unit,
                        record.unit.as_deref(),
                    )?;
                    let id = new_entry.id;
                    let label = new_entry.custom_label.clone();
                    let unit = record.unit.clone().or_else(|| new_entry.unit.clone());
                    staged_cache.insert(record.name.clone(), new_entry);
                    (id, label, unit)
                };

                // 2. Insert into telemetry_history
                history_stmt.execute(params![
                    metric_id,
                    record.timestamp_ms,
                    record.value,
                    record.str_value,
                    now_ms
                ])?;

                let val_json = match (record.value, &record.str_value) {
                    (Some(v), _) => serde_json::json!(v),
                    (None, Some(s)) => serde_json::json!(s),
                    _ => serde_json::json!(null),
                };

                points_to_broadcast.push(TelemetryPoint {
                    id: record.name.clone(),
                    utc: record.timestamp_ms,
                    value: val_json,
                    unit,
                    label,
                });
            }
        }

        let max_rows = i64::try_from(self.max_history_rows()).unwrap_or(i64::MAX);
        let total_rows: i64 =
            tx.query_row("SELECT COUNT(*) FROM telemetry_history", [], |r| r.get(0))?;
        if total_rows > max_rows {
            let excess = total_rows - max_rows;
            tx.execute(
                r#"
                DELETE FROM telemetry_history
                WHERE (metric_id, timestamp) IN (
                    SELECT metric_id, timestamp
                    FROM telemetry_history
                    ORDER BY timestamp ASC, metric_id ASC
                    LIMIT ?1
                )
                "#,
                params![excess],
            )?;
        }

        tx.commit()?;
        if !staged_cache.is_empty() {
            self.write_cache().extend(staged_cache);
        }
        Ok(points_to_broadcast)
    }

    /// Lists known metrics in the dictionary, bounded by [`Self::max_metrics_list`].
    pub fn list_metrics(&self) -> Result<Vec<MetricEntry>> {
        self.list_metrics_with_limit(self.max_metrics_list())
    }

    /// Lists known metrics in the dictionary up to `limit` (clamped by [`Self::max_metrics_list`]).
    pub fn list_metrics_with_limit(&self, limit: usize) -> Result<Vec<MetricEntry>> {
        let conn = self.lock_conn();
        let cap = i64::try_from(limit.min(self.max_metrics_list())).unwrap_or(i64::MAX);
        let mut stmt = conn.prepare(
            r#"
            SELECT id, name, unit, custom_label, display_order, is_visible
            FROM metric_dictionary
            ORDER BY COALESCE(display_order, 999999), name ASC
            LIMIT ?1
            "#,
        )?;

        let rows = stmt.query_map(params![cap], row_to_metric_entry)?;

        let mut list = Vec::new();
        for r in rows {
            list.push(r?);
        }
        Ok(list)
    }

    /// Returns the latest known point for each metric (optionally filtered by name/id or dashboard_only),
    /// bounded by [`Self::max_metrics_list`].
    pub fn get_latest_metrics(
        &self,
        filter_ids: Option<&[String]>,
        dashboard_only: bool,
    ) -> Result<Vec<LatestMetricEntry>> {
        self.get_latest_metrics_with_limit(filter_ids, dashboard_only, self.max_metrics_list())
    }

    /// Returns the latest known point for each metric with SQL-level `filter_ids` filtering and
    /// bounded `LIMIT` (clamped by [`Self::max_metrics_list`]).
    pub fn get_latest_metrics_with_limit(
        &self,
        filter_ids: Option<&[String]>,
        dashboard_only: bool,
        limit: usize,
    ) -> Result<Vec<LatestMetricEntry>> {
        let conn = self.lock_conn();
        let max_list = self.max_metrics_list();
        let cap = i64::try_from(limit.min(max_list)).unwrap_or(i64::MAX);
        let mut sql = String::from(
            r#"
            SELECT m.id, m.name, m.unit, m.custom_label, m.display_order, m.is_visible,
                   t.timestamp, t.value, t.str_value
            FROM metric_dictionary m
            LEFT JOIN telemetry_history t ON t.metric_id = m.id
                AND t.timestamp = (
                    SELECT MAX(sub.timestamp)
                    FROM telemetry_history sub
                    WHERE sub.metric_id = m.id
                )
            WHERE 1=1
            "#,
        );
        let mut bind_values: Vec<rusqlite::types::Value> = Vec::new();

        if dashboard_only {
            sql.push_str(" AND m.is_visible = 1 ");
        }

        if let Some(filters) = filter_ids
            && !filters.is_empty()
        {
            let max_filters = max_list.min(4096);
            let bounded = &filters[..filters.len().min(max_filters)];
            let mut name_placeholders = Vec::with_capacity(bounded.len());
            let mut id_placeholders = Vec::new();

            for f in bounded {
                bind_values.push(rusqlite::types::Value::Text(f.clone()));
                name_placeholders.push(format!("?{}", bind_values.len()));
            }
            for f in bounded {
                if let Ok(parsed_id) = f.parse::<i64>()
                    && parsed_id.to_string() == *f
                {
                    bind_values.push(rusqlite::types::Value::Integer(parsed_id));
                    id_placeholders.push(format!("?{}", bind_values.len()));
                }
            }

            sql.push_str(" AND (m.name IN (");
            sql.push_str(&name_placeholders.join(", "));
            sql.push(')');
            if !id_placeholders.is_empty() {
                sql.push_str(" OR m.id IN (");
                sql.push_str(&id_placeholders.join(", "));
                sql.push(')');
            }
            sql.push(')');
        }

        bind_values.push(rusqlite::types::Value::Integer(cap));
        sql.push_str(&format!(
            " ORDER BY COALESCE(m.display_order, 999999), m.name ASC LIMIT ?{}",
            bind_values.len()
        ));

        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(bind_values), |row| {
            let is_vis_int: i64 = row.get(5)?;
            Ok(LatestMetricEntry {
                id: row.get(0)?,
                name: row.get(1)?,
                unit: row.get(2)?,
                custom_label: row.get(3)?,
                display_order: row.get(4)?,
                is_visible: is_vis_int != 0,
                utc: row.get(6)?,
                value: row.get(7)?,
                str_value: row.get(8)?,
            })
        })?;

        let mut list = Vec::new();
        for r in rows {
            list.push(r?);
        }
        Ok(list)
    }

    /// Queries historical telemetry points for a given metric between start and end (in ms),
    /// bounded by [`Self::max_history_points`] (returning the most recent points sorted chronologically).
    pub fn get_history(
        &self,
        metric_name_or_id: &str,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<HistoryPoint>> {
        self.get_history_with_limit(
            metric_name_or_id,
            start_ms,
            end_ms,
            self.max_history_points(),
        )
    }

    /// Queries historical telemetry points for a given metric between start and end (in ms)
    /// up to `limit` (clamped by [`Self::max_history_points`]), returning the most recent points
    /// sorted chronologically (`timestamp ASC`) compatible with Open MCT.
    pub fn get_history_with_limit(
        &self,
        metric_name_or_id: &str,
        start_ms: i64,
        end_ms: i64,
        limit: usize,
    ) -> Result<Vec<HistoryPoint>> {
        let conn = self.lock_conn();
        let cap = i64::try_from(limit.min(self.max_history_points())).unwrap_or(i64::MAX);

        let metric_id: Option<i64> = if let Ok(num_id) = metric_name_or_id.parse::<i64>() {
            Some(num_id)
        } else {
            conn.query_row(
                "SELECT id FROM metric_dictionary WHERE name = ?1",
                params![metric_name_or_id],
                |row| row.get(0),
            )
            .ok()
        };

        let Some(m_id) = metric_id else {
            return Ok(Vec::new());
        };

        let mut stmt = conn.prepare(
            r#"
            SELECT timestamp, value, str_value
            FROM (
                SELECT timestamp, value, str_value
                FROM telemetry_history
                WHERE metric_id = ?1 AND timestamp >= ?2 AND timestamp <= ?3
                ORDER BY timestamp DESC
                LIMIT ?4
            )
            ORDER BY timestamp ASC
            "#,
        )?;

        let rows = stmt.query_map(params![m_id, start_ms, end_ms, cap], |row| {
            let utc: i64 = row.get(0)?;
            let v_num: Option<f64> = row.get(1)?;
            let v_str: Option<String> = row.get(2)?;

            let val_json = match (v_num, v_str) {
                (Some(v), _) => serde_json::json!(v),
                (None, Some(s)) => {
                    // Try parsing as boolean or number if stored as text
                    if let Ok(b) = s.parse::<bool>() {
                        serde_json::json!(b)
                    } else if let Ok(n) = s.parse::<f64>() {
                        serde_json::json!(n)
                    } else {
                        serde_json::json!(s)
                    }
                }
                _ => serde_json::json!(null),
            };

            Ok(HistoryPoint {
                utc,
                value: val_json,
            })
        })?;

        let mut history = Vec::new();
        for r in rows {
            history.push(r?);
        }
        Ok(history)
    }

    /// Adds a metric to the active dashboard.
    pub fn add_dashboard_card(&self, name: &str, label: Option<String>) -> Result<MetricEntry> {
        let mut conn = self.lock_conn();
        let tx = conn.transaction()?;

        let max_order: i64 = tx.query_row(
            "SELECT COALESCE(MAX(display_order), 0) FROM metric_dictionary WHERE is_visible = 1",
            [],
            |row| row.get(0),
        )?;

        let next_order = max_order + 1;

        tx.execute(
            r#"
            INSERT INTO metric_dictionary (name, custom_label, display_order, is_visible)
            VALUES (?1, ?2, ?3, 1)
            ON CONFLICT(name) DO UPDATE SET
                custom_label = COALESCE(?2, custom_label),
                display_order = ?3,
                is_visible = 1;
            "#,
            params![name, label, next_order],
        )?;

        let entry: MetricEntry = tx.query_row(
            "SELECT id, name, unit, custom_label, display_order, is_visible FROM metric_dictionary WHERE name = ?1",
            params![name],
            row_to_metric_entry,
        )?;

        tx.commit()?;
        self.write_cache()
            .insert(entry.name.clone(), CachedMetric::from(&entry));

        drop(conn);
        self.persist_to_yaml_if_needed()?;
        Ok(entry)
    }

    /// Updates label and/or display order for a dashboard card.
    pub fn update_dashboard_card(
        &self,
        id: i64,
        label: Option<String>,
        order: Option<i64>,
    ) -> Result<MetricEntry> {
        let mut conn = self.lock_conn();
        let tx = conn.transaction()?;

        if let Some(ref l) = label {
            tx.execute(
                "UPDATE metric_dictionary SET custom_label = ?1 WHERE id = ?2",
                params![l, id],
            )?;
        }

        if let Some(o) = order {
            tx.execute(
                "UPDATE metric_dictionary SET display_order = ?1, is_visible = 1 WHERE id = ?2",
                params![o, id],
            )?;
        }

        let entry: MetricEntry = tx.query_row(
            "SELECT id, name, unit, custom_label, display_order, is_visible FROM metric_dictionary WHERE id = ?1",
            params![id],
            row_to_metric_entry,
        )?;

        tx.commit()?;
        self.write_cache()
            .insert(entry.name.clone(), CachedMetric::from(&entry));

        drop(conn);
        self.persist_to_yaml_if_needed()?;
        Ok(entry)
    }

    /// Removes a metric card from the dashboard (sets `is_visible = 0`).
    pub fn remove_dashboard_card(&self, id: i64) -> Result<()> {
        let conn = self.lock_conn();
        conn.execute(
            "UPDATE metric_dictionary SET is_visible = 0, display_order = NULL WHERE id = ?1",
            params![id],
        )?;
        drop(conn);
        self.persist_to_yaml_if_needed()?;
        Ok(())
    }

    /// Clears all cards from the dashboard (sets `is_visible = 0` on all).
    pub fn clear_dashboard(&self) -> Result<()> {
        let conn = self.lock_conn();
        conn.execute(
            "UPDATE metric_dictionary SET is_visible = 0, display_order = NULL",
            [],
        )?;
        drop(conn);
        self.persist_to_yaml_if_needed()?;
        Ok(())
    }

    /// Persists visible dashboard cards back to YAML config file if configured.
    fn persist_to_yaml_if_needed(&self) -> Result<()> {
        let cfg_path = {
            let p = self.read_config_path();
            p.clone()
        };

        let Some(path) = cfg_path else {
            return Ok(());
        };

        let _sync_guard = dtnpm_core::HamConfig::config_file_sync_lock()
            .lock()
            .map_err(|_| anyhow::anyhow!("config sync lock poisoned"))?;

        let file = match open_regular_nofollow(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => {
                tracing::warn!(
                    path = %path.display(),
                    "Skipping SenML dashboard config persistence because config path could not be opened safely: {e}"
                );
                return Ok(());
            }
        };
        warn_if_permissive_mode(&path, "Station configuration file");
        let meta = match file.metadata() {
            Ok(m) => m,
            Err(_) => return Ok(()),
        };
        if meta.len() > MAX_CONFIG_FILE_BYTES {
            tracing::warn!(
                path = %path.display(),
                "Skipping SenML dashboard config persistence: config file exceeds {} bytes",
                MAX_CONFIG_FILE_BYTES
            );
            return Ok(());
        }

        let mut raw_bytes = Vec::new();
        if file
            .take(MAX_CONFIG_FILE_BYTES.saturating_add(1))
            .read_to_end(&mut raw_bytes)
            .is_err()
            || (raw_bytes.len() as u64) > MAX_CONFIG_FILE_BYTES
        {
            return Ok(());
        }
        let Ok(content) = String::from_utf8(raw_bytes) else {
            return Ok(());
        };

        let latest = self.get_latest_metrics(None, true)?;
        let metric_configs: Vec<DashboardMetricConfig> = latest
            .into_iter()
            .map(|m| DashboardMetricConfig {
                name: m.name,
                label: m.custom_label,
            })
            .collect();

        let is_toml = path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("toml"));

        let new_content = if is_toml {
            let senml_json = serde_json::to_value(dtnpm_core::config::SenmlConfig {
                metrics: metric_configs,
            })?;
            Some(dtnpm_core::HamConfig::patch_toml_section_from_json(
                &content,
                "senml",
                &senml_json,
            )?)
        } else {
            tracing::warn!(
                "Hot-writing legacy YAML config {}: comments and formatting are not preserved; migrate to config.toml for lossless persistence",
                path.display()
            );
            let mut val: yaml_serde::Value = match yaml_serde::from_str(&content) {
                Ok(v) => v,
                Err(_) => return Ok(()),
            };
            if let Some(map) = val.as_mapping_mut() {
                let senml_key = yaml_serde::Value::String("senml".to_string());
                let senml_val = yaml_serde::to_value(dtnpm_core::config::SenmlConfig {
                    metrics: metric_configs,
                })?;
                map.insert(senml_key, senml_val);
                Some(yaml_serde::to_string(&val)?)
            } else {
                None
            }
        };

        if let Some(serialized) = new_content {
            dtnpm_core::HamConfig::atomic_write_file_0600(&path, &serialized)?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_senml_storage_crud_and_idempotence() {
        let storage = SenmlStorage::new(None, None).unwrap();

        // 1. Initial config sync
        let initial_metrics = vec![
            DashboardMetricConfig {
                name: "urn:dtn:node1:power/bus_voltage".to_string(),
                label: Some("Tension Bus".to_string()),
            },
            DashboardMetricConfig {
                name: "urn:dtn:node1:temp/ambient".to_string(),
                label: Some("Temp. Ambiante".to_string()),
            },
        ];
        storage.sync_initial_config(&initial_metrics).unwrap();

        let metrics = storage.list_metrics().unwrap();
        assert_eq!(metrics.len(), 2);
        assert_eq!(metrics[0].name, "urn:dtn:node1:power/bus_voltage");
        assert_eq!(metrics[0].custom_label.as_deref(), Some("Tension Bus"));
        assert_eq!(metrics[0].display_order, Some(1));
        assert!(metrics[0].is_visible);

        // 2. Insert records (including a new discovered metric)
        let records = vec![
            NormalizedSenmlRecord {
                name: "urn:dtn:node1:power/bus_voltage".to_string(),
                value: Some(27.8),
                str_value: Some("27.8".to_string()),
                unit: Some("V".to_string()),
                timestamp_ms: 1731000000000,
            },
            NormalizedSenmlRecord {
                name: "urn:dtn:node1:power/bus_voltage".to_string(),
                value: Some(27.9),
                str_value: Some("27.9".to_string()),
                unit: Some("V".to_string()),
                timestamp_ms: 1731000060000,
            },
            NormalizedSenmlRecord {
                name: "urn:dtn:node1:solar/watts".to_string(),
                value: Some(150.0),
                str_value: Some("150".to_string()),
                unit: Some("W".to_string()),
                timestamp_ms: 1731000060000,
            },
        ];

        let points = storage.insert_records(&records).unwrap();
        assert_eq!(points.len(), 3);

        // 3. Idempotence test: inserting same records again must NOT create duplicate rows
        let points2 = storage.insert_records(&records).unwrap();
        assert_eq!(points2.len(), 3);

        let history = storage
            .get_history("urn:dtn:node1:power/bus_voltage", 0, 2000000000000)
            .unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[0].utc, 1731000000000);
        assert_eq!(history[0].value, serde_json::json!(27.8));
        assert_eq!(history[1].utc, 1731000060000);
        assert_eq!(history[1].value, serde_json::json!(27.9));

        // 4. Latest metrics: verify latest values resolved correctly
        let latest = storage.get_latest_metrics(None, false).unwrap();
        assert_eq!(latest.len(), 3);
        let bus_v = latest
            .iter()
            .find(|m| m.name == "urn:dtn:node1:power/bus_voltage")
            .unwrap();
        assert_eq!(bus_v.utc, Some(1731000060000));
        assert_eq!(bus_v.value, Some(27.9));
        assert_eq!(bus_v.unit.as_deref(), Some("V"));

        // 5. Dashboard-only filtering: newly discovered solar metric is NOT visible on dashboard by default
        let dashboard_latest = storage.get_latest_metrics(None, true).unwrap();
        assert_eq!(dashboard_latest.len(), 2);
        assert!(
            !dashboard_latest
                .iter()
                .any(|m| m.name == "urn:dtn:node1:solar/watts")
        );

        // 6. Add solar to dashboard
        storage
            .add_dashboard_card(
                "urn:dtn:node1:solar/watts",
                Some("Panneau Solaire".to_string()),
            )
            .unwrap();
        let dashboard_after = storage.get_latest_metrics(None, true).unwrap();
        assert_eq!(dashboard_after.len(), 3);
    }

    #[test]
    fn test_persist_dashboard_config_yaml_and_toml() {
        let dir = tempfile::tempdir().unwrap();

        // YAML persistence via pure-Rust yaml_serde
        let yaml_path = dir.path().join("station.yaml");
        std::fs::write(&yaml_path, "station: F4JXQ\n").unwrap();
        let storage_yaml = SenmlStorage::new(None, Some(yaml_path.clone())).unwrap();
        storage_yaml
            .add_dashboard_card("urn:dtn:temp", Some("Temp".to_string()))
            .unwrap();
        let saved_yaml = std::fs::read_to_string(&yaml_path).unwrap();
        assert!(saved_yaml.contains("senml:"));
        assert!(saved_yaml.contains("urn:dtn:temp"));

        // TOML persistence
        let toml_path = dir.path().join("station.toml");
        std::fs::write(&toml_path, "station = \"F4JXQ\"\n").unwrap();
        let storage_toml = SenmlStorage::new(None, Some(toml_path.clone())).unwrap();
        storage_toml
            .add_dashboard_card("urn:dtn:volt", Some("Volt".to_string()))
            .unwrap();
        let saved_toml = std::fs::read_to_string(&toml_path).unwrap();
        assert!(saved_toml.contains("[senml]") || saved_toml.contains("metrics"));
        assert!(saved_toml.contains("urn:dtn:volt"));
    }

    #[test]
    fn test_bounded_metric_cache_evicts_fifo_and_updates_in_place() {
        let mut cache = BoundedMetricCache::new(2);
        let mk = |id| CachedMetric {
            id,
            custom_label: None,
            unit: Some("V".to_string()),
        };

        cache.insert("m1".to_string(), mk(1));
        cache.insert("m2".to_string(), mk(2));
        // Updating an existing key must not evict another entry
        cache.insert("m1".to_string(), mk(10));
        assert_eq!(cache.map.len(), 2);
        assert_eq!(cache.get("m1").map(|m| m.id), Some(10));
        assert_eq!(cache.get("m2").map(|m| m.id), Some(2));

        // Inserting a 3rd distinct key evicts m1 (oldest)
        cache.insert("m3".to_string(), mk(3));
        assert_eq!(cache.map.len(), 2);
        assert!(cache.get("m1").is_none());
        assert_eq!(cache.get("m2").map(|m| m.id), Some(2));
        assert_eq!(cache.get("m3").map(|m| m.id), Some(3));
    }

    #[test]
    fn test_insert_records_runs_in_single_transaction() {
        let storage = SenmlStorage::new(None, None).unwrap();
        {
            let conn = storage.lock_conn();
            conn.execute_batch(
                "CREATE TRIGGER fail_second_history BEFORE INSERT ON telemetry_history \
                 WHEN NEW.timestamp = 2000 \
                 BEGIN SELECT RAISE(ABORT, 'simulated second row failure'); END;",
            )
            .unwrap();
        }
        let batch = vec![
            NormalizedSenmlRecord {
                name: "urn:dtn:tx:a".to_string(),
                value: Some(1.0),
                str_value: Some("1".to_string()),
                unit: Some("V".to_string()),
                timestamp_ms: 1000,
            },
            NormalizedSenmlRecord {
                name: "urn:dtn:tx:b".to_string(),
                value: Some(2.0),
                str_value: Some("2".to_string()),
                unit: Some("V".to_string()),
                timestamp_ms: 2000,
            },
        ];
        assert!(storage.insert_records(&batch).is_err());
        // Neither record from the failed batch must persist in telemetry_history
        let conn = storage.lock_conn();
        let count: i64 = conn
            .query_row("SELECT COUNT(*) FROM telemetry_history", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn test_insert_records_rollback_does_not_pollute_cache() -> Result<()> {
        let storage = SenmlStorage::new(None, None)?;
        storage.sync_initial_config(&[DashboardMetricConfig {
            name: "urn:dtn:tx:existing".to_string(),
            label: Some("Existing".to_string()),
        }])?;

        {
            let conn = storage.lock_conn();
            conn.execute_batch(
                "CREATE TRIGGER fail_tx_batch BEFORE INSERT ON telemetry_history \
                 WHEN NEW.timestamp = 2000 \
                 BEGIN SELECT RAISE(ABORT, 'simulated mid-batch failure'); END;",
            )?;
        }

        let failing_batch = vec![
            NormalizedSenmlRecord {
                name: "urn:dtn:tx:existing".to_string(),
                value: Some(12.5),
                str_value: Some("12.5".to_string()),
                unit: Some("V".to_string()),
                timestamp_ms: 1000,
            },
            NormalizedSenmlRecord {
                name: "urn:dtn:tx:new_a".to_string(),
                value: Some(1.0),
                str_value: Some("1".to_string()),
                unit: Some("A".to_string()),
                timestamp_ms: 1000,
            },
            NormalizedSenmlRecord {
                name: "urn:dtn:tx:new_b".to_string(),
                value: Some(2.0),
                str_value: Some("2".to_string()),
                unit: Some("W".to_string()),
                timestamp_ms: 2000,
            },
        ];

        assert!(storage.insert_records(&failing_batch).is_err());

        // Cache must not contain rolled-back metrics or rolled-back unit updates
        {
            let cache = storage.read_cache();
            assert!(!cache.contains_key("urn:dtn:tx:new_a"));
            assert!(!cache.contains_key("urn:dtn:tx:new_b"));
            let existing = cache
                .get("urn:dtn:tx:existing")
                .context("existing metric must remain cached")?;
            assert_eq!(existing.custom_label.as_deref(), Some("Existing"));
            assert_eq!(existing.unit, None);
        }

        // Database must have no telemetry rows and no rolled-back metrics/units
        {
            let conn = storage.lock_conn();
            let history_count: i64 =
                conn.query_row("SELECT COUNT(*) FROM telemetry_history", [], |r| r.get(0))?;
            assert_eq!(history_count, 0);
            let dict_count: i64 =
                conn.query_row("SELECT COUNT(*) FROM metric_dictionary", [], |r| r.get(0))?;
            assert_eq!(dict_count, 1);
            let db_unit: Option<String> = conn.query_row(
                "SELECT unit FROM metric_dictionary WHERE name = 'urn:dtn:tx:existing'",
                [],
                |r| r.get(0),
            )?;
            assert_eq!(db_unit, None);
        }

        // Subsequent valid batch must succeed cleanly (no stale foreign key IDs, and unit backfills)
        let recovery_batch = vec![
            NormalizedSenmlRecord {
                name: "urn:dtn:tx:existing".to_string(),
                value: Some(13.2),
                str_value: Some("13.2".to_string()),
                unit: Some("V".to_string()),
                timestamp_ms: 3000,
            },
            NormalizedSenmlRecord {
                name: "urn:dtn:tx:new_a".to_string(),
                value: Some(3.5),
                str_value: Some("3.5".to_string()),
                unit: Some("A".to_string()),
                timestamp_ms: 3000,
            },
        ];

        let points = storage.insert_records(&recovery_batch)?;
        assert_eq!(points.len(), 2);
        assert_eq!(points[0].label.as_deref(), Some("Existing"));
        assert_eq!(points[0].unit.as_deref(), Some("V"));
        assert_eq!(points[1].unit.as_deref(), Some("A"));

        let cache = storage.read_cache();
        assert_eq!(
            cache
                .get("urn:dtn:tx:existing")
                .and_then(|c| c.unit.as_deref()),
            Some("V")
        );
        assert_eq!(
            cache
                .get("urn:dtn:tx:new_a")
                .and_then(|c| c.unit.as_deref()),
            Some("A")
        );
        Ok(())
    }

    #[test]
    fn test_cache_hit_avoids_metric_dictionary_queries_and_stays_in_sync() -> Result<()> {
        let storage = SenmlStorage::new(None, None)?;
        storage.sync_initial_config(&[DashboardMetricConfig {
            name: "urn:dtn:burst:volt".to_string(),
            label: Some("Bus Voltage".to_string()),
        }])?;

        // Initial insert backfills unit into DB and cache
        let seed_points = storage.insert_records(&[NormalizedSenmlRecord {
            name: "urn:dtn:burst:volt".to_string(),
            value: Some(27.5),
            str_value: Some("27.5".to_string()),
            unit: Some("V".to_string()),
            timestamp_ms: 1000,
        }])?;
        assert_eq!(seed_points[0].label.as_deref(), Some("Bus Voltage"));
        assert_eq!(seed_points[0].unit.as_deref(), Some("V"));

        let volt_id = {
            let cache = storage.read_cache();
            let cached = cache
                .get("urn:dtn:burst:volt")
                .context("volt metric must be cached")?;
            assert_eq!(cached.custom_label.as_deref(), Some("Bus Voltage"));
            assert_eq!(cached.unit.as_deref(), Some("V"));
            cached.id
        };

        // Re-opening via from_connection preloads (id, custom_label, unit) into cache
        let reopened = SenmlStorage::from_connection(Arc::clone(&storage.conn), None)?;
        {
            let reopened_cache = reopened.read_cache();
            let cached = reopened_cache
                .get("urn:dtn:burst:volt")
                .context("reopened cache must contain volt metric")?;
            assert_eq!(cached.id, volt_id);
            assert_eq!(cached.custom_label.as_deref(), Some("Bus Voltage"));
            assert_eq!(cached.unit.as_deref(), Some("V"));
        }

        // Bypass storage to mutate DB row directly, then block INSERT/UPDATE on metric_dictionary:
        // a cache-hit burst must neither write to nor SELECT from metric_dictionary.
        {
            let conn = storage.lock_conn();
            conn.execute(
                "UPDATE metric_dictionary SET custom_label = 'DB_ONLY_SENTINEL', unit = 'DB_U' WHERE id = ?1",
                params![volt_id],
            )?;
            conn.execute_batch(
                "CREATE TRIGGER forbid_dict_insert BEFORE INSERT ON metric_dictionary \
                 BEGIN SELECT RAISE(ABORT, 'unexpected INSERT on cache hit'); END; \
                 CREATE TRIGGER forbid_dict_update BEFORE UPDATE ON metric_dictionary \
                 BEGIN SELECT RAISE(ABORT, 'unexpected UPDATE on cache hit'); END;",
            )?;
        }

        let burst_points = storage.insert_records(&[
            NormalizedSenmlRecord {
                name: "urn:dtn:burst:volt".to_string(),
                value: Some(27.6),
                str_value: Some("27.6".to_string()),
                unit: Some("V".to_string()),
                timestamp_ms: 2000,
            },
            NormalizedSenmlRecord {
                name: "urn:dtn:burst:volt".to_string(),
                value: Some(27.7),
                str_value: Some("27.7".to_string()),
                unit: None,
                timestamp_ms: 3000,
            },
        ])?;
        assert_eq!(burst_points.len(), 2);
        // Served from in-memory cache rather than SELECTing DB_ONLY_SENTINEL / DB_U
        assert_eq!(burst_points[0].label.as_deref(), Some("Bus Voltage"));
        assert_eq!(burst_points[0].unit.as_deref(), Some("V"));
        assert_eq!(burst_points[1].label.as_deref(), Some("Bus Voltage"));
        assert_eq!(burst_points[1].unit.as_deref(), Some("V"));

        // Drop test triggers and restore canonical unit in DB before testing mutators
        {
            let conn = storage.lock_conn();
            conn.execute_batch(
                "DROP TRIGGER forbid_dict_insert; DROP TRIGGER forbid_dict_update;",
            )?;
            conn.execute(
                "UPDATE metric_dictionary SET unit = 'V' WHERE id = ?1",
                params![volt_id],
            )?;
        }

        // update_dashboard_card keeps cached label in sync
        let updated =
            storage.update_dashboard_card(volt_id, Some("Main Bus".to_string()), Some(1))?;
        assert_eq!(updated.custom_label.as_deref(), Some("Main Bus"));
        let after_update = storage.insert_records(&[NormalizedSenmlRecord {
            name: "urn:dtn:burst:volt".to_string(),
            value: Some(27.8),
            str_value: Some("27.8".to_string()),
            unit: None,
            timestamp_ms: 4000,
        }])?;
        assert_eq!(after_update[0].label.as_deref(), Some("Main Bus"));
        assert_eq!(after_update[0].unit.as_deref(), Some("V"));

        // add_dashboard_card populates and updates cached label while preserving unit
        let added =
            storage.add_dashboard_card("urn:dtn:burst:temp", Some("CPU Temp".to_string()))?;
        {
            let cache = storage.read_cache();
            let cached = cache
                .get("urn:dtn:burst:temp")
                .context("added card must be cached")?;
            assert_eq!(cached.id, added.id);
            assert_eq!(cached.custom_label.as_deref(), Some("CPU Temp"));
            assert_eq!(cached.unit, None);
        }
        let temp_pt = storage.insert_records(&[NormalizedSenmlRecord {
            name: "urn:dtn:burst:temp".to_string(),
            value: Some(41.0),
            str_value: Some("41".to_string()),
            unit: Some("Cel".to_string()),
            timestamp_ms: 4000,
        }])?;
        assert_eq!(temp_pt[0].label.as_deref(), Some("CPU Temp"));
        assert_eq!(temp_pt[0].unit.as_deref(), Some("Cel"));

        storage.add_dashboard_card("urn:dtn:burst:temp", Some("Core Temp".to_string()))?;
        let temp_pt2 = storage.insert_records(&[NormalizedSenmlRecord {
            name: "urn:dtn:burst:temp".to_string(),
            value: Some(42.0),
            str_value: Some("42".to_string()),
            unit: None,
            timestamp_ms: 5000,
        }])?;
        assert_eq!(temp_pt2[0].label.as_deref(), Some("Core Temp"));
        assert_eq!(temp_pt2[0].unit.as_deref(), Some("Cel"));

        // sync_initial_config updates cached label while preserving stored unit
        storage.sync_initial_config(&[DashboardMetricConfig {
            name: "urn:dtn:burst:volt".to_string(),
            label: Some("Primary Bus".to_string()),
        }])?;
        let after_sync = storage.insert_records(&[NormalizedSenmlRecord {
            name: "urn:dtn:burst:volt".to_string(),
            value: Some(27.9),
            str_value: Some("27.9".to_string()),
            unit: None,
            timestamp_ms: 5000,
        }])?;
        assert_eq!(after_sync[0].label.as_deref(), Some("Primary Bus"));
        assert_eq!(after_sync[0].unit.as_deref(), Some("V"));

        // remove_dashboard_card and clear_dashboard preserve metric dictionary rows & cache consistency
        storage.remove_dashboard_card(volt_id)?;
        storage.clear_dashboard()?;
        let after_clear = storage.insert_records(&[NormalizedSenmlRecord {
            name: "urn:dtn:burst:volt".to_string(),
            value: Some(28.0),
            str_value: Some("28".to_string()),
            unit: None,
            timestamp_ms: 6000,
        }])?;
        assert_eq!(after_clear[0].label.as_deref(), Some("Primary Bus"));
        assert_eq!(after_clear[0].unit.as_deref(), Some("V"));
        Ok(())
    }

    #[test]
    fn test_same_batch_duplicate_new_metric_reuses_staged_cache() -> Result<()> {
        let storage = SenmlStorage::new(None, None)?;
        let batch = vec![
            NormalizedSenmlRecord {
                name: "urn:dtn:batch:rssi".to_string(),
                value: Some(-75.0),
                str_value: Some("-75".to_string()),
                unit: None,
                timestamp_ms: 1000,
            },
            NormalizedSenmlRecord {
                name: "urn:dtn:batch:rssi".to_string(),
                value: Some(-74.0),
                str_value: Some("-74".to_string()),
                unit: Some("dBm".to_string()),
                timestamp_ms: 2000,
            },
            NormalizedSenmlRecord {
                name: "urn:dtn:batch:rssi".to_string(),
                value: Some(-73.0),
                str_value: Some("-73".to_string()),
                unit: None,
                timestamp_ms: 3000,
            },
        ];

        let points = storage.insert_records(&batch)?;
        assert_eq!(points.len(), 3);
        assert_eq!(points[0].unit, None);
        assert_eq!(points[1].unit.as_deref(), Some("dBm"));
        assert_eq!(points[2].unit.as_deref(), Some("dBm"));

        let metrics = storage.list_metrics()?;
        assert_eq!(metrics.len(), 1);
        assert_eq!(metrics[0].unit.as_deref(), Some("dBm"));
        assert_eq!(
            storage
                .read_cache()
                .get("urn:dtn:batch:rssi")
                .and_then(|c| c.unit.as_deref()),
            Some("dBm")
        );
        Ok(())
    }

    #[test]
    fn test_readme_documents_adr0001_parser_bounds() {
        let readme = include_str!("../README.md");
        assert_eq!(crate::parser::MAX_SENML_PAYLOAD_BYTES, 1024 * 1024);
        assert_eq!(crate::parser::MAX_SENML_RECORDS, 4096);
        assert!(
            readme.contains("1 MiB / 4,096 records max"),
            "README.md must document ADR 0001 1 MiB / 4,096 records cap"
        );
        assert!(
            !readme.contains("2 MiB") && !readme.contains("1,000 records"),
            "README.md must not retain stale 2 MiB / 1,000 records cap"
        );
    }

    #[test]
    fn test_history_query_is_bounded_to_default_limit() -> Result<()> {
        let storage = SenmlStorage::new(None, None)?;
        let records: Vec<NormalizedSenmlRecord> = (0..10_050i64)
            .map(|i| NormalizedSenmlRecord {
                name: "urn:dtn:bound:temp".to_string(),
                value: Some(i as f64),
                str_value: None,
                unit: Some("Cel".to_string()),
                timestamp_ms: 1_700_000_000_000 + i * 1000,
            })
            .collect();
        storage.insert_records(&records)?;

        let history = storage.get_history("urn:dtn:bound:temp", 0, i64::MAX)?;
        assert_eq!(history.len(), DEFAULT_MAX_HISTORY_POINTS);
        // Must preserve chronological ASC order and keep the most recent points
        assert_eq!(history[0].utc, 1_700_000_000_000 + 50 * 1000);
        assert_eq!(
            history[DEFAULT_MAX_HISTORY_POINTS - 1].utc,
            1_700_000_000_000 + 10_049 * 1000
        );
        Ok(())
    }

    #[test]
    fn test_retention_cap_prunes_oldest_rows_and_metrics_queries_are_bounded() -> Result<()> {
        let storage = SenmlStorage::new(None, None)?
            .with_max_history_rows(25)
            .with_max_history_points(10)
            .with_max_metrics_list(3);

        // 1. Insert 40 points across batches: retention cap must prune oldest rows leaving newest 25
        let batch1: Vec<NormalizedSenmlRecord> = (0..20i64)
            .map(|i| NormalizedSenmlRecord {
                name: "urn:dtn:ret:a".to_string(),
                value: Some(i as f64),
                str_value: None,
                unit: Some("V".to_string()),
                timestamp_ms: 1000 + i * 100,
            })
            .collect();
        storage.insert_records(&batch1)?;

        let batch2: Vec<NormalizedSenmlRecord> = (20..40i64)
            .map(|i| NormalizedSenmlRecord {
                name: "urn:dtn:ret:a".to_string(),
                value: Some(i as f64),
                str_value: None,
                unit: Some("V".to_string()),
                timestamp_ms: 1000 + i * 100,
            })
            .collect();
        storage.insert_records(&batch2)?;

        let total_rows: i64 =
            storage
                .lock_conn()
                .query_row("SELECT COUNT(*) FROM telemetry_history", [], |r| r.get(0))?;
        assert_eq!(total_rows, 25);

        let min_ts: i64 = storage.lock_conn().query_row(
            "SELECT MIN(timestamp) FROM telemetry_history",
            [],
            |r| r.get(0),
        )?;
        // Oldest 15 rows (indices 0..15) must have been purged; index 15 has ts = 1000 + 1500 = 2500
        assert_eq!(min_ts, 1000 + 15 * 100);

        // 2. get_history respects configured max_history_points (10)
        let hist = storage.get_history("urn:dtn:ret:a", 0, i64::MAX)?;
        assert_eq!(hist.len(), 10);
        assert_eq!(hist[0].utc, 1000 + 30 * 100);
        assert_eq!(hist[9].utc, 1000 + 39 * 100);

        // 3. list_metrics and get_latest_metrics respect max_metrics_list (3),
        //    while SQL WHERE filter_ids finds metrics beyond the LIMIT cap by name or numeric id.
        let metric_records: Vec<NormalizedSenmlRecord> = (0..6i64)
            .map(|i| NormalizedSenmlRecord {
                name: format!("urn:dtn:list:m{i:02}"),
                value: Some(i as f64),
                str_value: None,
                unit: None,
                timestamp_ms: 5000 + i,
            })
            .collect();
        storage.insert_records(&metric_records)?;

        let listed = storage.list_metrics()?;
        assert_eq!(listed.len(), 3);

        let latest_unfiltered = storage.get_latest_metrics(None, false)?;
        assert_eq!(latest_unfiltered.len(), 3);

        // Metric m05 is past the LIMIT 3 alphabetically, but SQL WHERE filtering must still locate it
        let target_name = "urn:dtn:list:m05".to_string();
        let filtered_by_name =
            storage.get_latest_metrics(Some(std::slice::from_ref(&target_name)), false)?;
        assert_eq!(filtered_by_name.len(), 1);
        assert_eq!(filtered_by_name[0].name, target_name);
        assert_eq!(filtered_by_name[0].value, Some(5.0));

        // Numeric ID filtering via SQL WHERE must also locate it
        let target_id_str = filtered_by_name[0].id.to_string();
        let filtered_by_id = storage.get_latest_metrics(Some(&[target_id_str]), false)?;
        assert_eq!(filtered_by_id.len(), 1);
        assert_eq!(filtered_by_id[0].name, target_name);

        Ok(())
    }
}
