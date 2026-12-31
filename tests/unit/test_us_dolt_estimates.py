"""DoltHub 추정치 두 표 — 관측일이 아니라 **커밋 시각**이 PIT 축이다 (source_expansion 10).

dolt 바이너리는 CI에 없으므로 명령 출력만 흉내 낸다. 진짜 이력 전체로 돌린 결과는
조사 문서에 있다.
"""

from __future__ import annotations

import datetime as dt
import re
from decimal import Decimal
from pathlib import Path

import pyarrow as pyar
import pyarrow.parquet as pq
import pytest

from collector.lake import DataRoot
from collector.us.ops import derive
from collector.us.sources import dolt
from collector.us.store.writer import latest_snapshot

DAY1, DAY2 = dt.date(2026, 12, 7), dt.date(2026, 12, 20)
C1, C2, C3 = "2026-12-10 00:33:19.337", "2026-12-20 15:44:41.238", "2026-12-21 01:00:00"


def _fake_run(commits: list[tuple[str, str]], added: dict[str, list[dt.date]], calls=None):
    """``_run`` 대역. ``added`` 는 커밋 → 그 커밋이 더하거나 고친 관측일."""

    def run(_repo: Path, *args: str) -> str:
        query = args[-1]
        if calls is not None:
            calls.append(query)
        if "from dolt_diff where" in query:
            return "commit_hash,date\n" + "".join(f"{h},{at}\n" for h, at in commits)
        out = ""
        for stmt in query.split(";"):
            at = re.search(r"'([^']+)' as c", stmt).group(1)
            rev = re.search(r"dolt_diff\('([^~]+)~'", stmt).group(1)
            assert "diff_type <> 'removed'" in stmt
            out += "d,c\n" + "".join(f"{d} 00:00:00,{at}\n" for d in added.get(rev, []))
        return out

    return run


def _export(rows: list[dict], *, sales: bool = False):
    value = pyar.int64() if sales else pyar.decimal128(7, 2)

    def export(_repo: Path, _table: str, dest: Path) -> Path:
        dest.parent.mkdir(parents=True, exist_ok=True)
        names = ["consensus", *([] if sales else ["recent"]), "high", "low", "year_ago"]
        n = len(rows)
        cols = {
            # dolt table export 는 DATE 를 timestamp 로 쓴다
            "date": pyar.array(
                [dt.datetime.combine(r["date"], dt.time()) for r in rows], pyar.timestamp("us")
            ),
            "act_symbol": pyar.array([r["symbol"] for r in rows]),
            "period": pyar.array([r.get("period", "Current Year") for r in rows]),
            "period_end_date": pyar.array([dt.datetime(2027, 9, 30)] * n, pyar.timestamp("us")),
            "count": pyar.array([13] * n, pyar.int32()),
        }
        for name in names:
            cols[name] = pyar.array([r["value"] for r in rows], value)
        pq.write_table(pyar.table(cols), dest)
        return dest

    return export


@pytest.fixture
def root(tmp_path, monkeypatch) -> DataRoot:
    monkeypatch.setattr(dolt, "head_commit", lambda _p: "bbbbbbbb22222222")
    return DataRoot(tmp_path)


def test_commit_time_is_the_latest_commit_that_touched_the_day(monkeypatch) -> None:
    """한 관측일이 커밋 둘에 걸치면 늦은 쪽 — 이르게 잡으면 미래를 본다."""
    monkeypatch.setattr(
        dolt,
        "_run",
        _fake_run([("a", C1), ("b", C2), ("c", C3)], {"a": [DAY1], "b": [DAY2], "c": [DAY1]}),
    )
    got = dolt.observation_commits(Path("x"), "eps_estimate")
    assert got == {
        DAY1: dt.datetime(2026, 12, 21, 1, tzinfo=dt.UTC),
        DAY2: dt.datetime(2026, 12, 20, 15, 44, 41, 238000, tzinfo=dt.UTC),
    }


def test_every_commit_is_visited_across_batches(monkeypatch) -> None:
    """나눠 보내도 빠지는 커밋이 없다."""
    first = dt.date(2024, 1, 1)
    commits = [(f"h{i}", "2026-12-10 00:00:00") for i in range(250)]
    added = {f"h{i}": [first + dt.timedelta(days=i)] for i in range(250)}
    calls: list[str] = []
    monkeypatch.setattr(dolt, "_run", _fake_run(commits, added, calls))
    assert len(dolt.observation_commits(Path("x"), "eps_estimate")) == 250
    assert len(calls) == 1 + 3


def test_no_history_is_an_error(monkeypatch) -> None:
    monkeypatch.setattr(dolt, "_run", _fake_run([], {}))
    with pytest.raises(dolt.DoltError, match="커밋 이력이 없다"):
        dolt.observation_commits(Path("x"), "eps_estimate")


def test_eps_snapshot_carries_commit_time_and_source_rev(root, monkeypatch) -> None:
    rows = [
        {"date": DAY1, "symbol": "AAPL", "value": Decimal("9.45")},
        {"date": DAY2, "symbol": "AAPL", "value": Decimal("9.50")},
        {"date": DAY2, "symbol": "ZZ", "value": None},
    ]
    monkeypatch.setattr(dolt, "_run", _fake_run([("a", C1), ("b", C2)], {"a": [DAY1], "b": [DAY2]}))
    monkeypatch.setattr(dolt, "export_table", _export(rows))
    result = dolt.load_eps_estimates(root, snapshot_date="2026-12-24")
    got = pq.read_table(result["path"]).to_pylist()
    assert result["rows"] == 3
    by = {(r["date"], r["symbol"]): r for r in got}
    first = by[(DAY1, "AAPL")]
    assert first["consensus"] == Decimal("9.45") and first["n_estimates"] == 13
    assert first["committed_at"] == dt.datetime(2026, 12, 10, 0, 33, 19, 337000, tzinfo=dt.UTC)
    assert first["committed_at"].date() > first["date"]
    assert by[(DAY2, "ZZ")]["consensus"] is None  # 결측을 버리지 않는다
    assert {r["source_rev"] for r in got} == {"bbbbbbbb22222222"}
    assert not list((root.output / "_tmp").iterdir())


def test_sales_snapshot_keeps_dollar_integers(root, monkeypatch) -> None:
    rows = [{"date": DAY1, "symbol": "AAPL", "value": 526_900_000_000}]
    monkeypatch.setattr(dolt, "_run", _fake_run([("a", C1)], {"a": [DAY1]}))
    monkeypatch.setattr(dolt, "export_table", _export(rows, sales=True))
    result = dolt.load_sales_estimates(root, snapshot_date="2026-12-24")
    (row,) = pq.read_table(result["path"]).to_pylist()
    assert row["consensus"] == 526_900_000_000 and "recent" not in row


@pytest.mark.parametrize("case", ["orphan", "duplicate"])
def test_failure_leaves_no_snapshot_and_no_staging(root, monkeypatch, case) -> None:
    """커밋 시각을 모르는 관측일이나 겹친 키가 있으면 굳히지 않는다."""
    row = {"date": DAY1, "symbol": "AAPL", "value": Decimal("1.00")}
    extra = {**row, "date": DAY2} if case == "orphan" else dict(row)
    monkeypatch.setattr(dolt, "_run", _fake_run([("a", C1)], {"a": [DAY1]}))
    monkeypatch.setattr(dolt, "export_table", _export([row, extra]))
    with pytest.raises((dolt.DoltError, ValueError), match="커밋 시각을 못 찾은|유일하지 않다"):
        dolt.load_eps_estimates(root, snapshot_date="2026-12-24")
    assert latest_snapshot(root, "dolt_eps_estimates") is None
    assert not list((root.output / "_tmp").iterdir())


def test_daily_derive_wrapper_builds_both_tables() -> None:
    """원천은 주 1회 갱신되고 매일 derive 가 바뀐 날만 굳힌다 — 목록에서 빠지면 안 된다."""
    wrapper = Path(__file__).resolve().parents[2] / "deploy/prod/bin/us-derive-daily.sh"
    names = re.search(r"DAILY_TABLES:-([^}]+)\}", wrapper.read_text()).group(1).split(",")
    assert {"dolt-eps-estimates", "dolt-sales-estimates"} <= set(names)
    assert set(names) <= set(derive.RECIPES)
