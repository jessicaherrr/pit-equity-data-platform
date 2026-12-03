"""The look-ahead test has to fail when there is look-ahead.

A test that never fails proves nothing, so this takes the fixture warehouse,
copies it, moves one source date in one row past the row's trade date, and
checks that dbt's no_look_ahead test catches exactly that column.

Needs a built fixture warehouse (`make fixture-e2e`).
"""

import shutil
from pathlib import Path

import duckdb
import pytest
from dbt.cli.main import dbtRunner

from common.settings import REPO_ROOT

FIXTURE_DIR = REPO_ROOT / "data_fixture"
WAREHOUSE = FIXTURE_DIR / "gold" / "warehouse.duckdb"

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(not WAREHOUSE.exists(), reason="run `make fixture-e2e` first"),
]


def run_lookahead_tests(warehouse: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> dict:
    monkeypatch.setenv("PIT_DATA_DIR", str(FIXTURE_DIR))
    monkeypatch.setenv("PIT_WAREHOUSE", str(warehouse))
    result = dbtRunner().invoke(
        [
            "test",
            "--project-dir", str(REPO_ROOT / "dbt"),
            "--profiles-dir", str(REPO_ROOT / "dbt"),
            "--target-path", str(tmp_path / "target"),
            "--log-path", str(tmp_path / "logs"),
            "--select", "research_features_daily,test_name:no_look_ahead",
        ]
    )  # fmt: skip
    assert result.exception is None, result.exception
    return {r.node.name: r.status for r in result.result}


def test_lookahead_check_passes_on_clean_warehouse(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    copy = tmp_path / "clean.duckdb"
    shutil.copy(WAREHOUSE, copy)

    statuses = run_lookahead_tests(copy, tmp_path, monkeypatch)

    assert statuses, "no look-ahead tests were selected"
    assert set(statuses.values()) == {"pass"}


def test_lookahead_check_fails_on_one_injected_row(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    copy = tmp_path / "injected.duckdb"
    shutil.copy(WAREHOUSE, copy)
    with duckdb.connect(str(copy)) as con:
        # One row now claims to use a net income figure published the day after
        # the row's own date. Nothing else in the table changes.
        security_id, trade_date = con.execute(
            """
            select security_id, trade_date
            from research_features_daily
            where net_income_known_date is not null
            order by security_id, trade_date
            limit 1
            """
        ).fetchone()
        con.execute(
            """
            update research_features_daily
            set net_income_known_date = trade_date + interval 1 day
            where security_id = ? and trade_date = ?
            """,
            [security_id, trade_date],
        )

    statuses = run_lookahead_tests(copy, tmp_path, monkeypatch)

    failed = sorted(name for name, status in statuses.items() if status != "pass")
    assert failed == ["no_look_ahead__net_income"]
