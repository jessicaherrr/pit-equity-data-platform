"""The Dagster code location loads and the asset graph is wired end to end."""

import os

import dagster as dg
import pytest

from common.settings import REPO_ROOT, data_dir


@pytest.fixture(scope="module")
def repo() -> dg.RepositoryDefinition:
    manifest = REPO_ROOT / "dbt" / "target" / "manifest.json"
    if not manifest.exists():
        from dbt.cli.main import dbtRunner

        # The source paths read PIT_DATA_DIR, so parsing needs it set.
        os.environ.setdefault("PIT_DATA_DIR", str(data_dir()))

        dbt_dir = str(REPO_ROOT / "dbt")
        result = dbtRunner().invoke(["parse", "--project-dir", dbt_dir, "--profiles-dir", dbt_dir])
        assert result.success, result.exception
    from orchestration.definitions import defs

    return defs.get_repository_def()


def test_every_dbt_source_is_written_by_a_spark_asset(repo: dg.RepositoryDefinition) -> None:
    graph = repo.asset_graph
    staging = [k for k in graph.get_all_asset_keys() if k.path[0].startswith("stg_")]
    assert staging
    for key in staging:
        for parent in graph.get(key).parent_keys:
            assert graph.has(parent), (
                f"{key.to_user_string()} reads {parent.to_user_string()}, which nothing writes"
            )
            assert parent.path[0] == "silver"
            assert not graph.get(parent).is_external


def test_tick_chain_is_partitioned_and_nothing_else_is(repo: dg.RepositoryDefinition) -> None:
    graph = repo.asset_graph
    partitioned = sorted(
        k.to_user_string() for k in graph.get_all_asset_keys() if graph.get(k).partitions_def
    )
    assert partitioned == [
        "bronze/ticks_quotes",
        "bronze/ticks_trades",
        "raw/synthetic_ticks",
        "silver/bars_1min",
        "silver/microstructure_daily",
        "silver/quotes_clean",
        "silver/quotes_rejected",
        "silver/tick_quality",
        "silver/trades_clean",
        "silver/trades_rejected",
    ]


def test_lookahead_tests_are_asset_checks(repo: dg.RepositoryDefinition) -> None:
    checks = {c.name for c in repo.asset_graph.asset_check_keys}
    assert "no_look_ahead__net_income" in checks
    assert "no_look_ahead__cpi" in checks


def test_jobs(repo: dg.RepositoryDefinition) -> None:
    jobs = {j.name for j in repo.get_all_jobs()}
    assert {"synthetic_ticks_daily", "refresh_everything_else"} <= jobs
