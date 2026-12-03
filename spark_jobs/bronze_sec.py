"""Bronze: SEC EDGAR raw files -> Delta.

bronze/sec_companyfacts       one row per company per bulk download; facts kept nested
bronze/sec_filings            one row per filing (from submissions), with acceptance time
bronze/sec_companies          one row per company per download (name, tickers, SIC, former names)
bronze/sec_company_tickers    SEC's current ticker -> CIK map

companyfacts.zip is ~1.3 GB compressed and ~15 GB of JSON. Zip archives are not
splittable, but they do allow random access to members. So instead of
unzipping to disk I distribute the member names across tasks, each task opens
the archive and reads only its own members, and Spark parses the JSON in the
JVM with from_json.

The schema is the important part. Facts are keyed by concept name
(facts.us-gaap.Revenues...), and there are thousands of distinct concepts. Schema
inference would turn every concept into its own struct field and produce a
schema with thousands of columns. Declaring the variable levels as MapType keeps
it to one small, fixed schema.
"""

import json
import logging
import zipfile
from collections.abc import Iterator

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from common.lake import Lake
from common.raw_zone import RawFile, list_raw
from spark_jobs.io import append, unloaded, with_file_metadata, with_static_metadata

log = logging.getLogger(__name__)
SOURCE = "sec_edgar"

FACT = T.StructType(
    [
        T.StructField("start", T.StringType()),
        T.StructField("end", T.StringType()),
        T.StructField("val", T.DoubleType()),
        T.StructField("accn", T.StringType()),
        T.StructField("fy", T.IntegerType()),
        T.StructField("fp", T.StringType()),
        T.StructField("form", T.StringType()),
        T.StructField("filed", T.StringType()),
        T.StructField("frame", T.StringType()),
    ]
)
CONCEPT = T.StructType(
    [
        T.StructField("label", T.StringType()),
        T.StructField("description", T.StringType()),
        T.StructField("units", T.MapType(T.StringType(), T.ArrayType(FACT))),
    ]
)
COMPANYFACTS = T.StructType(
    [
        T.StructField("cik", T.LongType()),
        T.StructField("entityName", T.StringType()),
        # taxonomy -> concept -> {label, description, units}
        T.StructField("facts", T.MapType(T.StringType(), T.MapType(T.StringType(), CONCEPT))),
    ]
)

FILING_COLUMNS = [
    "accessionNumber",
    "filingDate",
    "reportDate",
    "acceptanceDateTime",
    "form",
    "primaryDocument",
]
FILINGS = T.StructType([T.StructField(c, T.ArrayType(T.StringType())) for c in FILING_COLUMNS])
SUBMISSIONS = T.StructType(
    [
        T.StructField("cik", T.StringType()),
        T.StructField("name", T.StringType()),
        T.StructField("sic", T.StringType()),
        T.StructField("sicDescription", T.StringType()),
        T.StructField("fiscalYearEnd", T.StringType()),
        T.StructField("tickers", T.ArrayType(T.StringType())),
        T.StructField("exchanges", T.ArrayType(T.StringType())),
        T.StructField(
            "formerNames",
            T.ArrayType(
                T.StructType(
                    [
                        T.StructField("name", T.StringType()),
                        T.StructField("from", T.StringType()),
                        T.StructField("to", T.StringType()),
                    ]
                )
            ),
        ),
        T.StructField("filings", T.StructType([T.StructField("recent", FILINGS)])),
    ]
)


def read_zip_members(zip_path: str, members: Iterator[str]) -> Iterator[Row]:
    """Runs on executors: open the archive once per partition, read assigned members."""
    with zipfile.ZipFile(zip_path) as zf:
        for name in members:
            yield Row(member=name, json=zf.read(name).decode("utf-8"))


def parse_companyfacts(spark: SparkSession, raw: RawFile, partitions: int) -> DataFrame:
    with zipfile.ZipFile(raw.path) as zf:
        members = [n for n in zf.namelist() if n.startswith("CIK") and n.endswith(".json")]
    zip_path = str(raw.path)
    docs = spark.sparkContext.parallelize(members, numSlices=max(1, min(partitions, len(members))))
    text = spark.createDataFrame(
        docs.mapPartitions(lambda it: read_zip_members(zip_path, it)),
        "member string, json string",
    )
    parsed = text.select("member", F.from_json("json", COMPANYFACTS).alias("doc"))
    return with_static_metadata(
        parsed.select(
            F.coalesce(
                F.col("doc.cik"), F.regexp_extract("member", r"CIK(\d+)", 1).cast("long")
            ).alias("cik"),
            F.col("doc.entityName").alias("entity_name"),
            F.col("doc.facts").alias("facts"),
            F.col("member").alias("_member"),
        ),
        SOURCE,
        raw,
    )


def load_companyfacts(spark: SparkSession, lake: Lake) -> int:
    path = lake.bronze("sec_companyfacts")
    todo = unloaded(spark, path, list_raw(lake, "sec", "companyfacts", "companyfacts.zip"))
    # One task per ~200 companies keeps each task's JSON well under a GB.
    for raw in todo:
        log.info("companyfacts: loading %s", raw.path)
        append(parse_companyfacts(spark, raw, partitions=200), path)
    return len(todo)


def load_submissions(spark: SparkSession, lake: Lake) -> int:
    """Filings from both the main submissions files and their extra history pages."""
    filings_path = lake.bronze("sec_filings")
    all_files = list_raw(lake, "sec", "submissions", "CIK*.json")
    todo = unloaded(spark, filings_path, all_files)
    if not todo:
        return 0
    main = [str(f.path) for f in todo if "-submissions-" not in f.path.name]
    pages = [str(f.path) for f in todo if "-submissions-" in f.path.name]

    frames = []
    if main:
        docs = with_file_metadata(
            spark.read.schema(SUBMISSIONS).option("multiLine", True).json(main), SOURCE
        )
        frames.append(explode_filings(docs, F.col("cik").cast("long"), "filings.recent"))
        companies = docs.select(
            F.col("cik").cast("long").alias("cik"),
            "name",
            "sic",
            F.col("sicDescription").alias("sic_description"),
            F.col("fiscalYearEnd").alias("fiscal_year_end"),
            "tickers",
            "exchanges",
            F.col("formerNames").alias("former_names"),
            "_source",
            "_ingested_at",
            "_file",
        )
        append(companies, lake.bronze("sec_companies"))
    if pages:
        # Extra pages hold the same column arrays at the top level; the CIK is only in the name.
        docs = with_file_metadata(
            spark.read.schema(FILINGS).option("multiLine", True).json(pages), SOURCE
        )
        cik = F.regexp_extract(F.col("_file"), r"CIK(\d{10})-submissions", 1).cast("long")
        frames.append(explode_filings(docs, cik, None))

    filings = frames[0] if len(frames) == 1 else frames[0].unionByName(frames[1])
    append(filings, filings_path)
    return len(todo)


def explode_filings(docs: DataFrame, cik: F.Column, prefix: str | None) -> DataFrame:
    """Submissions store filings column-wise (one array per field). Zip them into rows."""
    cols = [F.col(f"{prefix}.{c}" if prefix else c) for c in FILING_COLUMNS]
    zipped = docs.select(
        cik.alias("cik"),
        F.explode(F.arrays_zip(*cols)).alias("f"),
        "_source",
        "_ingested_at",
        "_file",
    )
    # arrays_zip names struct fields after the source columns' last path element.
    return zipped.select(
        "cik",
        F.col("f.accessionNumber").alias("accession_number"),
        F.col("f.filingDate").alias("filing_date"),
        F.col("f.reportDate").alias("report_date"),
        F.col("f.acceptanceDateTime").alias("acceptance_datetime"),
        F.col("f.form").alias("form"),
        F.col("f.primaryDocument").alias("primary_document"),
        "_source",
        "_ingested_at",
        "_file",
    )


def load_company_tickers(spark: SparkSession, lake: Lake) -> int:
    path = lake.bronze("sec_company_tickers")
    todo = unloaded(spark, path, list_raw(lake, "sec", "company_tickers", "company_tickers.json"))
    for raw in todo:
        rows = json.loads(raw.path.read_bytes()).values()
        df = spark.createDataFrame(
            [(int(r["cik_str"]), r["ticker"], r["title"]) for r in rows],
            "cik long, ticker string, title string",
        )
        append(with_static_metadata(df, SOURCE, raw), path)
    return len(todo)


def run(spark: SparkSession, lake: Lake) -> dict[str, int]:
    return {
        "company_tickers_files": load_company_tickers(spark, lake),
        "submissions_files": load_submissions(spark, lake),
        "companyfacts_files": load_companyfacts(spark, lake),
    }
