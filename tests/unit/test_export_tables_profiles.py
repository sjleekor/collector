"""export_tables.toml(full)과 export_tables_nightly.toml(nightly)의 계약.

야간 profile은 표 20개·청크·파티션이 full과 같고, 큰 두 표의 `columns`만 다르다.
modeler verify_raw가 같은 표 집합을 요구하므로 표가 하나라도 빠지면 안 된다.
"""

from __future__ import annotations

import tomllib
from pathlib import Path

CONFIG_DIR = Path(__file__).resolve().parents[2] / "tools/raw-parquet-exporter/config"
FULL = CONFIG_DIR / "export_tables.toml"
NIGHTLY = CONFIG_DIR / "export_tables_nightly.toml"

# modeler 서빙 경로(metric_vintages·metrics_normalize·flow·kr_reference·quality)가 읽는 컬럼.
# raw_id는 raw_id_range 청크 키라 서빙이 안 읽어도 남긴다.
XBRL_COLUMNS = {
    "raw_id", "corp_code", "ticker", "bsns_year", "reprt_code", "rcept_no", "concept_id",
    "concept_name", "label_ko", "context_id", "dimensions", "value_numeric", "instant_date",
    "period_start", "period_end",
}  # fmt: skip
FLOW_COLUMNS = {"trade_date", "ticker", "market", "metric_code", "value", "source"}


def _load(path: Path) -> list[dict]:
    return tomllib.loads(path.read_text(encoding="utf-8"))["tables"]


def test_both_profiles_have_the_same_twenty_tables_in_order() -> None:
    full, nightly = _load(FULL), _load(NIGHTLY)
    assert len(full) == 20
    assert [t["name"] for t in full] == [t["name"] for t in nightly]


def test_nightly_differs_from_full_only_in_the_two_big_tables_columns() -> None:
    full = {t["name"]: t for t in _load(FULL)}
    nightly = {t["name"]: t for t in _load(NIGHTLY)}
    assert all("columns" not in t for t in full.values())
    projected = {name for name, t in nightly.items() if "columns" in t}
    assert projected == {"dart_xbrl_fact_raw", "krx_security_flow_raw"}
    for name, table in nightly.items():
        assert {k: v for k, v in table.items() if k != "columns"} == full[name]
    assert (
        tomllib.loads(FULL.read_text())["defaults"]
        == tomllib.loads(NIGHTLY.read_text())["defaults"]
    )


def test_nightly_column_lists_are_exactly_the_serving_columns() -> None:
    nightly = {t["name"]: t for t in _load(NIGHTLY)}
    assert set(nightly["dart_xbrl_fact_raw"]["columns"]) == XBRL_COLUMNS
    assert set(nightly["krx_security_flow_raw"]["columns"]) == FLOW_COLUMNS
    for name in ("dart_xbrl_fact_raw", "krx_security_flow_raw"):
        columns = nightly[name]["columns"]
        assert len(columns) == len(set(columns))
        assert "raw_payload" not in columns
        needed = set(nightly[name].get("order_by", []))
        assert needed <= set(columns)
