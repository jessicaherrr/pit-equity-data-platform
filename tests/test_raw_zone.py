from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from common.lake import Lake
from common.raw_zone import batch_name, find_cached, list_raw, parse_batch_name, write_raw

T0 = datetime(2026, 1, 5, 14, 30, tzinfo=UTC)


def test_batch_name_round_trips() -> None:
    assert batch_name(T0) == "ingested_at=20260105T143000Z"
    assert parse_batch_name(batch_name(T0)) == T0


def test_raw_files_are_immutable(tmp_path: Path) -> None:
    lake = Lake(tmp_path)
    write_raw(lake, "src", "ds", "a.json", b"1", T0)
    with pytest.raises(FileExistsError):
        write_raw(lake, "src", "ds", "a.json", b"2", T0)


def test_partial_files_are_never_listed(tmp_path: Path) -> None:
    lake = Lake(tmp_path)
    path = write_raw(lake, "src", "ds", "a.json", b"1", T0)
    (path.parent / "b.json.partial").write_bytes(b"half a download")
    assert [f.path.name for f in list_raw(lake, "src", "ds")] == ["a.json"]


def test_find_cached_returns_newest_copy_within_max_age(tmp_path: Path) -> None:
    lake = Lake(tmp_path)
    write_raw(lake, "src", "ds", "a.json", b"old", T0)
    write_raw(lake, "src", "ds", "a.json", b"new", T0 + timedelta(days=3))
    now = T0 + timedelta(days=5)

    fresh = find_cached(lake, "src", "ds", "a.json", timedelta(days=7), now)
    assert fresh is not None and fresh.path.read_bytes() == b"new"
    assert find_cached(lake, "src", "ds", "a.json", timedelta(days=1), now) is None
    # max_age=None: history that can no longer change is cached forever.
    assert find_cached(lake, "src", "ds", "a.json", None, now + timedelta(days=999)) is not None
    assert find_cached(lake, "src", "ds", "other.json", None, now) is None
