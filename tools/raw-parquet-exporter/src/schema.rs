use std::collections::{HashMap, HashSet};

use crate::config::{required_projection_columns, TableConfig};
use crate::db::ColumnInfo;
use crate::error::{ExporterError, Result};
use crate::manifest::{ManifestColumn, ManifestSchema};

use sha2::{Digest, Sha256};

pub fn pg_type_display(column: &ColumnInfo) -> String {
    match (
        column.udt_name.as_str(),
        column.numeric_precision,
        column.numeric_scale,
    ) {
        ("numeric", Some(precision), Some(scale)) => format!("numeric({precision},{scale})"),
        _ => column.data_type.clone(),
    }
}

pub fn arrow_type_for_pg(column: &ColumnInfo) -> String {
    match column.udt_name.as_str() {
        "int8" => "Int64".to_string(),
        "int4" => "Int32".to_string(),
        "bool" => "Boolean".to_string(),
        "date" => "Date32".to_string(),
        "timestamptz" => "Timestamp(Microsecond, UTC)".to_string(),
        "timestamp" => "Timestamp(Microsecond, None)".to_string(),
        "numeric" => {
            let precision = column.numeric_precision.unwrap_or(38);
            let scale = column.numeric_scale.unwrap_or(10);
            format!("Decimal128({precision},{scale})")
        }
        "jsonb" | "uuid" | "text" | "varchar" | "bpchar" => "LargeUtf8".to_string(),
        _ => "LargeUtf8".to_string(),
    }
}

/// Keep only the columns the table's `columns` projection names, in database
/// order (ordinal positions stay as in the source, so the manifest schema hash
/// of a projected table is stable). A table without a projection is returned
/// unchanged. Unknown projected columns and dropped required columns are errors.
pub fn project_columns(table: &TableConfig, columns: &[ColumnInfo]) -> Result<Vec<ColumnInfo>> {
    let Some(wanted) = table.columns.as_ref() else {
        return Ok(columns.to_vec());
    };
    let present: HashSet<&str> = columns.iter().map(|c| c.column_name.as_str()).collect();
    let unknown: Vec<&str> = wanted
        .iter()
        .map(String::as_str)
        .filter(|name| !present.contains(name))
        .collect();
    if !unknown.is_empty() {
        return Err(ExporterError::InvalidConfig(format!(
            "{} columns projection names unknown column(s): {}",
            table.name,
            unknown.join(", ")
        )));
    }
    let wanted: HashSet<&str> = wanted.iter().map(String::as_str).collect();
    let projected: Vec<ColumnInfo> = columns
        .iter()
        .filter(|c| wanted.contains(c.column_name.as_str()))
        .cloned()
        .collect();
    for required in required_projection_columns(table) {
        if !projected.iter().any(|c| c.column_name == required) {
            return Err(ExporterError::InvalidConfig(format!(
                "{} columns projection drops `{required}`, which chunking/partitioning/order_by needs",
                table.name
            )));
        }
    }
    Ok(projected)
}

/// Apply every table's projection to the introspected columns, in place.
pub fn project_columns_by_table(
    tables: &[TableConfig],
    columns_by_table: &mut HashMap<String, Vec<ColumnInfo>>,
) -> Result<()> {
    for table in tables {
        if let Some(columns) = columns_by_table.get(&table.name) {
            let projected = project_columns(table, columns)?;
            columns_by_table.insert(table.name.clone(), projected);
        }
    }
    Ok(())
}

pub fn build_manifest_schema(columns: &[ColumnInfo]) -> Result<ManifestSchema> {
    let manifest_columns = columns
        .iter()
        .map(manifest_column_for_pg)
        .collect::<Vec<_>>();
    let canonical = serde_json::to_vec(&manifest_columns).map_err(ExporterError::from)?;
    let mut hasher = Sha256::new();
    hasher.update(canonical);
    let hash = hex_encode(&hasher.finalize());

    Ok(ManifestSchema {
        hash_algorithm: "sha256".to_string(),
        hash,
        columns: manifest_columns,
    })
}

pub fn manifest_column_for_pg(column: &ColumnInfo) -> ManifestColumn {
    ManifestColumn {
        name: column.column_name.clone(),
        ordinal_position: column.ordinal_position,
        nullable: column.is_nullable,
        pg_type: pg_type_display(column),
        pg_data_type: column.data_type.clone(),
        pg_udt_name: column.udt_name.clone(),
        arrow_type: arrow_type_for_pg(column),
        column_default: column.column_default.clone(),
        numeric_precision: column.numeric_precision,
        numeric_scale: column.numeric_scale,
        datetime_precision: column.datetime_precision,
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    fn column(udt_name: &str, data_type: &str) -> ColumnInfo {
        ColumnInfo {
            table_name: "t".to_string(),
            column_name: "c".to_string(),
            ordinal_position: 1,
            is_nullable: false,
            data_type: data_type.to_string(),
            udt_name: udt_name.to_string(),
            column_default: None,
            numeric_precision: None,
            numeric_scale: None,
            datetime_precision: None,
        }
    }

    #[test]
    fn maps_jsonb_to_large_utf8() {
        assert_eq!(arrow_type_for_pg(&column("jsonb", "jsonb")), "LargeUtf8");
    }

    #[test]
    fn maps_uuid_to_large_utf8() {
        assert_eq!(arrow_type_for_pg(&column("uuid", "uuid")), "LargeUtf8");
    }

    #[test]
    fn maps_timestamptz_to_utc_timestamp() {
        assert_eq!(
            arrow_type_for_pg(&column("timestamptz", "timestamp with time zone")),
            "Timestamp(Microsecond, UTC)"
        );
    }

    #[test]
    fn manifest_schema_hash_is_stable_for_same_columns() {
        let columns = vec![column("int8", "bigint"), column("jsonb", "jsonb")];

        let left = build_manifest_schema(&columns).unwrap();
        let right = build_manifest_schema(&columns).unwrap();

        assert_eq!(left.hash_algorithm, "sha256");
        assert_eq!(left.hash.len(), 64);
        assert_eq!(left.hash, right.hash);
        assert_eq!(left.columns[1].arrow_type, "LargeUtf8");
    }

    fn named(name: &str, ordinal: i32, udt: &str) -> ColumnInfo {
        ColumnInfo {
            column_name: name.to_string(),
            ordinal_position: ordinal,
            ..column(udt, udt)
        }
    }

    fn flow_table(columns: Option<&[&str]>) -> TableConfig {
        TableConfig {
            name: "flow".to_string(),
            priority: crate::config::Priority::P0,
            extract_strategy: crate::config::ExtractStrategy::DateMonth,
            extract_key: None,
            date_column: Some("trade_date".to_string()),
            chunk_rows: None,
            output_partitions: vec!["year(trade_date)".to_string()],
            order_by: vec!["trade_date".to_string(), "ticker".to_string()],
            jsonb_columns: vec!["raw_payload".to_string()],
            columns: columns.map(|c| c.iter().map(|s| s.to_string()).collect()),
        }
    }

    fn flow_columns() -> Vec<ColumnInfo> {
        vec![
            named("raw_id", 1, "int8"),
            named("trade_date", 2, "date"),
            named("ticker", 3, "text"),
            named("value", 4, "text"),
            named("raw_payload", 5, "jsonb"),
        ]
    }

    #[test]
    fn projection_keeps_database_order_and_ordinals() {
        let table = flow_table(Some(&["value", "ticker", "trade_date"]));
        let projected = project_columns(&table, &flow_columns()).unwrap();
        let names: Vec<_> = projected.iter().map(|c| c.column_name.as_str()).collect();
        assert_eq!(names, ["trade_date", "ticker", "value"]);
        assert_eq!(projected[0].ordinal_position, 2);
    }

    #[test]
    fn projection_changes_schema_hash_but_is_stable() {
        let all = flow_columns();
        let table = flow_table(Some(&["trade_date", "ticker", "value"]));
        let a = project_columns(&table, &all).unwrap();
        let b = project_columns(&table, &all).unwrap();
        let full = build_manifest_schema(&all).unwrap();
        assert_eq!(
            build_manifest_schema(&a).unwrap().hash,
            build_manifest_schema(&b).unwrap().hash
        );
        assert_ne!(build_manifest_schema(&a).unwrap().hash, full.hash);
        assert_eq!(build_manifest_schema(&a).unwrap().columns.len(), 3);
    }

    #[test]
    fn no_projection_returns_every_column() {
        let projected = project_columns(&flow_table(None), &flow_columns()).unwrap();
        assert_eq!(projected.len(), 5);
    }

    #[test]
    fn projection_rejects_unknown_column() {
        let table = flow_table(Some(&["trade_date", "ticker", "nope"]));
        let err = project_columns(&table, &flow_columns())
            .unwrap_err()
            .to_string();
        assert!(err.contains("nope"), "{err}");
    }

    #[test]
    fn projection_rejects_dropped_required_column() {
        let table = flow_table(Some(&["trade_date", "value"]));
        let err = project_columns(&table, &flow_columns())
            .unwrap_err()
            .to_string();
        assert!(err.contains("ticker"), "{err}");
    }
}
