use std::collections::HashSet;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::{ExporterError, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Priority {
    P0,
    P1,
    P2,
}

impl Priority {
    pub fn parse(value: &str) -> std::result::Result<Self, String> {
        value.parse()
    }
}

impl FromStr for Priority {
    type Err = String;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        match value.trim().to_ascii_uppercase().as_str() {
            "P0" => Ok(Self::P0),
            "P1" => Ok(Self::P1),
            "P2" => Ok(Self::P2),
            other => Err(format!("expected P0, P1, or P2, got `{other}`")),
        }
    }
}

impl<'de> Deserialize<'de> for Priority {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        value.parse().map_err(serde::de::Error::custom)
    }
}

impl fmt::Display for Priority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::P0 => f.write_str("P0"),
            Self::P1 => f.write_str("P1"),
            Self::P2 => f.write_str("P2"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExtractStrategy {
    RawIdRange,
    DateMonth,
    FullTable,
    SnapshotItems,
    EmptyTable,
}

impl fmt::Display for ExtractStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::RawIdRange => f.write_str("raw_id_range"),
            Self::DateMonth => f.write_str("date_month"),
            Self::FullTable => f.write_str("full_table"),
            Self::SnapshotItems => f.write_str("snapshot_items"),
            Self::EmptyTable => f.write_str("empty_table"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExportConfig {
    #[serde(default)]
    pub defaults: Defaults,
    #[serde(default)]
    pub tables: Vec<TableConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Defaults {
    #[serde(default = "default_compression")]
    pub compression: String,
    #[serde(default = "default_row_group_rows")]
    pub row_group_rows: u64,
    #[serde(default = "default_target_file_bytes")]
    pub target_file_bytes: u64,
    #[serde(default = "default_db_read_connections")]
    pub db_read_connections: u16,
    #[serde(default = "default_writer_workers")]
    pub writer_workers: u16,
}

impl Default for Defaults {
    fn default() -> Self {
        Self {
            compression: default_compression(),
            row_group_rows: default_row_group_rows(),
            target_file_bytes: default_target_file_bytes(),
            db_read_connections: default_db_read_connections(),
            writer_workers: default_writer_workers(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TableConfig {
    pub name: String,
    pub priority: Priority,
    pub extract_strategy: ExtractStrategy,
    #[serde(default)]
    pub extract_key: Option<String>,
    #[serde(default)]
    pub date_column: Option<String>,
    #[serde(default)]
    pub chunk_rows: Option<i64>,
    #[serde(default)]
    pub output_partitions: Vec<String>,
    #[serde(default)]
    pub order_by: Vec<String>,
    #[serde(default)]
    pub jsonb_columns: Vec<String>,
    /// Opt-in column projection. `None` exports every column of the table.
    /// When set, only these columns are selected, written and hashed into the
    /// manifest schema. Columns the extraction needs (key, date, partitions,
    /// order_by) must be listed. Used by the nightly serving profile.
    #[serde(default)]
    pub columns: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeConfig {
    #[serde(default)]
    pub source: SourceConfig,
    #[serde(default)]
    pub output: OutputConfig,
    /// Opt-in (`--pg-snapshot`): import this exported PostgreSQL snapshot so
    /// every query of the process reads one database state. Never read from
    /// the runtime TOML; a snapshot id is only valid while its holder lives.
    #[serde(skip)]
    pub pg_snapshot_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceConfig {
    #[serde(default = "default_source_name")]
    pub name: String,
    #[serde(default = "default_dsn_env")]
    pub dsn_env: String,
    #[serde(default = "default_schema")]
    pub schema: String,
    #[serde(default = "default_read_only")]
    pub read_only: bool,
}

impl Default for SourceConfig {
    fn default() -> Self {
        Self {
            name: default_source_name(),
            dsn_env: default_dsn_env(),
            schema: default_schema(),
            read_only: default_read_only(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutputConfig {
    #[serde(default = "default_output_root")]
    pub root: PathBuf,
    #[serde(default = "default_snapshot_date")]
    pub snapshot_date: String,
    #[serde(default = "default_tmp_root")]
    pub tmp_root: PathBuf,
}

impl Default for OutputConfig {
    fn default() -> Self {
        Self {
            root: default_output_root(),
            snapshot_date: default_snapshot_date(),
            tmp_root: default_tmp_root(),
        }
    }
}

pub fn load_export_config(path: impl AsRef<Path>) -> Result<ExportConfig> {
    let path = resolve_config_path(path.as_ref());
    let text = fs::read_to_string(&path).map_err(|source| ExporterError::ReadFile {
        path: path.clone(),
        source,
    })?;
    let config: ExportConfig =
        toml::from_str(&text).map_err(|source| ExporterError::ParseToml {
            path: path.clone(),
            source,
        })?;
    config.validate()?;
    Ok(config)
}

pub fn load_runtime_config(path: impl AsRef<Path>) -> Result<RuntimeConfig> {
    let path = resolve_config_path(path.as_ref());
    let text = fs::read_to_string(&path).map_err(|source| ExporterError::ReadFile {
        path: path.clone(),
        source,
    })?;
    toml::from_str(&text).map_err(|source| ExporterError::ParseToml { path, source })
}

pub fn resolve_config_path(path: &Path) -> PathBuf {
    if path.exists() || path.is_absolute() {
        return path.to_path_buf();
    }

    let tool_relative = Path::new("tools/raw-parquet-exporter").join(path);
    if tool_relative.exists() {
        return tool_relative;
    }

    path.to_path_buf()
}

impl ExportConfig {
    pub fn validate(&self) -> Result<()> {
        if self.tables.is_empty() {
            return Err(ExporterError::InvalidConfig(
                "at least one [[tables]] entry is required".to_string(),
            ));
        }

        let mut seen = HashSet::new();
        for table in &self.tables {
            validate_simple_identifier(&table.name)?;
            if !seen.insert(table.name.as_str()) {
                return Err(ExporterError::InvalidConfig(format!(
                    "duplicate table config `{}`",
                    table.name
                )));
            }

            match table.extract_strategy {
                ExtractStrategy::RawIdRange => {
                    let key = table.extract_key.as_deref().ok_or_else(|| {
                        ExporterError::InvalidConfig(format!(
                            "{} uses raw_id_range but extract_key is missing",
                            table.name
                        ))
                    })?;
                    validate_simple_identifier(key)?;
                    let chunk_rows = table
                        .chunk_rows
                        .unwrap_or(self.defaults.row_group_rows as i64);
                    if chunk_rows <= 0 {
                        return Err(ExporterError::InvalidConfig(format!(
                            "{} chunk_rows must be positive",
                            table.name
                        )));
                    }
                }
                ExtractStrategy::DateMonth => {
                    let column = table.date_column.as_deref().ok_or_else(|| {
                        ExporterError::InvalidConfig(format!(
                            "{} uses date_month but date_column is missing",
                            table.name
                        ))
                    })?;
                    validate_simple_identifier(column)?;
                }
                ExtractStrategy::FullTable
                | ExtractStrategy::SnapshotItems
                | ExtractStrategy::EmptyTable => {}
            }

            for column in &table.order_by {
                validate_simple_identifier(column)?;
            }
            for column in &table.jsonb_columns {
                validate_simple_identifier(column)?;
            }
            validate_column_projection(table)?;
        }

        Ok(())
    }

    pub fn selected_tables(
        &self,
        names: &[String],
        priority: Option<Priority>,
    ) -> Result<Vec<TableConfig>> {
        let requested: HashSet<&str> = names.iter().map(String::as_str).collect();
        let mut selected = Vec::new();

        for table in &self.tables {
            if !requested.is_empty() && !requested.contains(table.name.as_str()) {
                continue;
            }
            if let Some(priority) = priority {
                if table.priority != priority {
                    continue;
                }
            }
            selected.push(table.clone());
        }

        if !requested.is_empty() {
            let configured: HashSet<&str> = self
                .tables
                .iter()
                .map(|table| table.name.as_str())
                .collect();
            let missing: Vec<&str> = requested.difference(&configured).copied().collect();
            if !missing.is_empty() {
                return Err(ExporterError::InvalidConfig(format!(
                    "unknown table(s): {}",
                    missing.join(", ")
                )));
            }
        }

        Ok(selected)
    }
}

/// Source column an `output_partitions` entry reads: `bsns_year` or `year(trade_date)`.
fn partition_source_column(partition: &str) -> &str {
    match (partition.find('('), partition.ends_with(')')) {
        (Some(open), true) => &partition[open + 1..partition.len() - 1],
        _ => partition,
    }
}

/// Columns that must stay in a projection, because chunking, partitioning or
/// ordering reads them. `raw_id` is always needed by `raw_id_range` exports.
pub fn required_projection_columns(table: &TableConfig) -> Vec<String> {
    let mut required: Vec<String> = Vec::new();
    let mut push = |name: &str| {
        if !required.iter().any(|existing| existing == name) {
            required.push(name.to_string());
        }
    };
    if table.extract_strategy == ExtractStrategy::RawIdRange {
        push("raw_id");
    }
    if table.extract_strategy == ExtractStrategy::RawIdRange {
        if let Some(key) = table.extract_key.as_deref() {
            push(key);
        }
    }
    if table.extract_strategy == ExtractStrategy::DateMonth {
        if let Some(column) = table.date_column.as_deref() {
            push(column);
        }
    }
    for partition in &table.output_partitions {
        push(partition_source_column(partition));
    }
    for column in &table.order_by {
        push(column);
    }
    required
}

fn validate_column_projection(table: &TableConfig) -> Result<()> {
    let Some(columns) = table.columns.as_ref() else {
        return Ok(());
    };
    if columns.is_empty() {
        return Err(ExporterError::InvalidConfig(format!(
            "{} columns must not be empty (omit it to export every column)",
            table.name
        )));
    }
    if matches!(
        table.extract_strategy,
        ExtractStrategy::SnapshotItems | ExtractStrategy::EmptyTable
    ) {
        return Err(ExporterError::InvalidConfig(format!(
            "{} uses {} which does not support a columns projection",
            table.name, table.extract_strategy
        )));
    }
    let mut seen = HashSet::new();
    for column in columns {
        validate_simple_identifier(column)?;
        if !seen.insert(column.as_str()) {
            return Err(ExporterError::InvalidConfig(format!(
                "{} columns lists `{column}` twice",
                table.name
            )));
        }
    }
    for required in required_projection_columns(table) {
        if !seen.contains(required.as_str()) {
            return Err(ExporterError::InvalidConfig(format!(
                "{} columns projection drops `{required}`, which chunking/partitioning/order_by needs",
                table.name
            )));
        }
    }
    Ok(())
}

pub fn validate_simple_identifier(identifier: &str) -> Result<()> {
    let mut chars = identifier.chars();
    let Some(first) = chars.next() else {
        return Err(ExporterError::InvalidIdentifier(identifier.to_string()));
    };

    if !(first == '_' || first.is_ascii_alphabetic()) {
        return Err(ExporterError::InvalidIdentifier(identifier.to_string()));
    }

    if !chars.all(|ch| ch == '_' || ch.is_ascii_alphanumeric()) {
        return Err(ExporterError::InvalidIdentifier(identifier.to_string()));
    }

    Ok(())
}

fn default_compression() -> String {
    "zstd".to_string()
}

fn default_row_group_rows() -> u64 {
    131_072
}

fn default_target_file_bytes() -> u64 {
    536_870_912
}

fn default_db_read_connections() -> u16 {
    2
}

fn default_writer_workers() -> u16 {
    4
}

fn default_source_name() -> String {
    "local_mydb".to_string()
}

fn default_dsn_env() -> String {
    "DB_DSN".to_string()
}

fn default_schema() -> String {
    "public".to_string()
}

fn default_read_only() -> bool {
    true
}

fn default_output_root() -> PathBuf {
    PathBuf::from("data_lake/raw_postgres")
}

fn default_snapshot_date() -> String {
    "2026-06-19".to_string()
}

fn default_tmp_root() -> PathBuf {
    PathBuf::from("data_lake/_tmp/raw_export")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_priority_case_insensitively() {
        assert_eq!("p0".parse::<Priority>().unwrap(), Priority::P0);
        assert!("p3".parse::<Priority>().is_err());
    }

    #[test]
    fn rejects_invalid_table_identifier() {
        let config = r#"
            [[tables]]
            name = "bad-name"
            priority = "P0"
            extract_strategy = "full_table"
        "#;
        let parsed: ExportConfig = toml::from_str(config).unwrap();

        assert!(parsed.validate().is_err());
    }

    fn parse_table(extra: &str, strategy: &str) -> ExportConfig {
        let config = format!(
            r#"
            [[tables]]
            name = "t"
            priority = "P0"
            extract_strategy = "{strategy}"
            extract_key = "raw_id"
            date_column = "trade_date"
            output_partitions = ["year(trade_date)", "month(trade_date)"]
            order_by = ["trade_date", "ticker"]
            jsonb_columns = ["raw_payload"]
            {extra}
        "#
        );
        toml::from_str(&config).unwrap()
    }

    #[test]
    fn columns_projection_is_optional() {
        let parsed = parse_table("", "date_month");
        assert!(parsed.tables[0].columns.is_none());
        parsed.validate().unwrap();
    }

    #[test]
    fn columns_projection_may_exclude_a_jsonb_column() {
        let parsed = parse_table(
            r#"columns = ["trade_date", "ticker", "value"]"#,
            "date_month",
        );
        parsed.validate().unwrap();
    }

    #[test]
    fn columns_projection_must_keep_partition_and_order_columns() {
        let parsed = parse_table(r#"columns = ["trade_date", "value"]"#, "date_month");
        let err = parsed.validate().unwrap_err().to_string();
        assert!(err.contains("ticker"), "{err}");
        let parsed = parse_table(r#"columns = ["ticker", "value"]"#, "date_month");
        let err = parsed.validate().unwrap_err().to_string();
        assert!(err.contains("trade_date"), "{err}");
    }

    #[test]
    fn columns_projection_for_raw_id_range_must_keep_raw_id() {
        let parsed = parse_table(r#"columns = ["trade_date", "ticker"]"#, "raw_id_range");
        let err = parsed.validate().unwrap_err().to_string();
        assert!(err.contains("raw_id"), "{err}");
        let ok = parse_table(
            r#"columns = ["raw_id", "trade_date", "ticker"]"#,
            "raw_id_range",
        );
        ok.validate().unwrap();
    }

    #[test]
    fn columns_projection_rejects_empty_duplicate_and_bad_identifiers() {
        assert!(parse_table("columns = []", "date_month")
            .validate()
            .is_err());
        assert!(parse_table(
            r#"columns = ["trade_date", "ticker", "ticker"]"#,
            "date_month"
        )
        .validate()
        .is_err());
        assert!(parse_table(
            r#"columns = ["trade_date", "ticker", "bad-col"]"#,
            "date_month"
        )
        .validate()
        .is_err());
    }

    #[test]
    fn shipped_full_and_nightly_profiles_validate_and_share_the_table_set() {
        let full: ExportConfig =
            toml::from_str(include_str!("../config/export_tables.toml")).unwrap();
        let nightly: ExportConfig =
            toml::from_str(include_str!("../config/export_tables_nightly.toml")).unwrap();
        full.validate().unwrap();
        nightly.validate().unwrap();
        assert_eq!(full.tables.len(), 20);
        let names = |c: &ExportConfig| c.tables.iter().map(|t| t.name.clone()).collect::<Vec<_>>();
        assert_eq!(names(&full), names(&nightly));
        assert!(full.tables.iter().all(|t| t.columns.is_none()));
        let projected: Vec<_> = nightly
            .tables
            .iter()
            .filter(|t| t.columns.is_some())
            .map(|t| t.name.as_str())
            .collect();
        assert_eq!(projected, ["dart_xbrl_fact_raw", "krx_security_flow_raw"]);
    }

    #[test]
    fn requires_extract_key_for_raw_id_range() {
        let config = r#"
            [[tables]]
            name = "dart_xbrl_fact_raw"
            priority = "P0"
            extract_strategy = "raw_id_range"
        "#;
        let parsed: ExportConfig = toml::from_str(config).unwrap();

        assert!(parsed.validate().is_err());
    }
}
