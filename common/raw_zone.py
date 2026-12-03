"""Immutable raw zone.

Every ingestion run writes into a new folder named after its start time
(`ingested_at=20261202T143000Z`). Files are never overwritten, so the raw zone
is a complete record of what each source returned and when I asked for it.
Bronze reads every batch; silver decides which version of a record wins.

The cache check is what keeps re-runs cheap: before calling an API, a client
asks for the newest copy of the same file across all batches and reuses it if
it is young enough.
"""

import os
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from common.lake import Lake

BATCH_PREFIX = "ingested_at="
BATCH_FORMAT = "%Y%m%dT%H%M%SZ"


@dataclass(frozen=True)
class RawFile:
    path: Path
    ingested_at: datetime


def batch_name(ingested_at: datetime) -> str:
    return BATCH_PREFIX + ingested_at.astimezone(UTC).strftime(BATCH_FORMAT)


def parse_batch_name(name: str) -> datetime:
    if not name.startswith(BATCH_PREFIX):
        raise ValueError(f"not a raw batch folder: {name}")
    return datetime.strptime(name[len(BATCH_PREFIX) :], BATCH_FORMAT).replace(tzinfo=UTC)


def write_raw(
    lake: Lake, source: str, dataset: str, filename: str, content: bytes, ingested_at: datetime
) -> Path:
    target = lake.raw_dataset(source, dataset) / batch_name(ingested_at) / filename
    if target.exists():
        raise FileExistsError(f"raw files are immutable, refusing to overwrite {target}")
    target.parent.mkdir(parents=True, exist_ok=True)
    # Write to a temp name and rename, so a crash never leaves a half-written
    # file that a later run would mistake for a cached download.
    tmp = target.with_name(target.name + ".partial")
    tmp.write_bytes(content)
    os.replace(tmp, target)
    return target


def list_raw(lake: Lake, source: str, dataset: str, pattern: str = "*") -> list[RawFile]:
    root = lake.raw_dataset(source, dataset)
    if not root.exists():
        return []
    files = []
    for batch in sorted(root.glob(BATCH_PREFIX + "*")):
        ingested_at = parse_batch_name(batch.name)
        files.extend(
            RawFile(p, ingested_at)
            for p in sorted(batch.glob(pattern))
            if p.is_file() and not p.name.endswith(".partial")
        )
    return files


def find_cached(
    lake: Lake,
    source: str,
    dataset: str,
    filename: str,
    max_age: timedelta | None,
    now: datetime | None = None,
) -> RawFile | None:
    """Newest copy of `filename`, or None if there is none or it is older than max_age.

    max_age=None means any copy is good enough (used for history that can no
    longer change, like a delisted ticker's prices).
    """
    now = now or datetime.now(UTC)
    copies = [f for f in list_raw(lake, source, dataset, filename) if f.path.name == filename]
    if not copies:
        return None
    newest = max(copies, key=lambda f: f.ingested_at)
    if max_age is not None and now - newest.ingested_at > max_age:
        return None
    return newest


def write_raw_stream(
    lake: Lake,
    source: str,
    dataset: str,
    filename: str,
    chunks: Iterable[bytes],
    ingested_at: datetime,
) -> Path:
    """Like write_raw, for downloads too large to hold in memory (the 1.3 GB EDGAR zip)."""
    target = lake.raw_dataset(source, dataset) / batch_name(ingested_at) / filename
    if target.exists():
        raise FileExistsError(f"raw files are immutable, refusing to overwrite {target}")
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + ".partial")
    with tmp.open("wb") as f:
        for chunk in chunks:
            f.write(chunk)
    os.replace(tmp, target)
    return target
