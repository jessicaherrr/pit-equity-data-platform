"""Folder layout of the lake.

raw/{source}/{dataset}/ingested_at={UTC timestamp}/{file}   files exactly as downloaded
bronze/{table}                                              Delta, parsed + ingestion metadata
silver/{table}                                              Delta, cleaned and conformed
gold/warehouse.duckdb                                       dbt marts
"""

from dataclasses import dataclass
from pathlib import Path

from common.settings import data_dir


@dataclass(frozen=True)
class Lake:
    root: Path

    @classmethod
    def from_env(cls) -> "Lake":
        return cls(data_dir())

    @property
    def raw(self) -> Path:
        return self.root / "raw"

    @property
    def warehouse(self) -> Path:
        return self.root / "gold" / "warehouse.duckdb"

    def raw_dataset(self, source: str, dataset: str) -> Path:
        return self.raw / source / dataset

    def bronze(self, table: str) -> str:
        return str(self.root / "bronze" / table)

    def silver(self, table: str) -> str:
        return str(self.root / "silver" / table)
