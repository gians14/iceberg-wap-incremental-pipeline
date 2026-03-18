# Apache Iceberg WAP Incremental Pipeline

A practical demonstration of the **Write-Audit-Publish (WAP)** pattern on Apache Iceberg with PySpark, applied to a real-world incremental ingestion and reprocessing scenario.

---

## The Use Case

Consider a table that receives **daily incremental updates**, each snapshot tagged with the `max_ingestion_timestamp` of the data it contains. A bug in the pipeline corrupts data for one or more past days (e.g. truncated email addresses). The data needs to be reprocessed from the corrected source.

The naive approach — overwrite the affected data directly — risks exposing an inconsistent state to concurrent readers. The WAP pattern solves this by isolating the reprocessing on a branch, validating it, and only then publishing it atomically to `main`.

### Reprocessing Flow

```
main branch
  │
  ├─ snapshot_1  (initial backfill, 2026-01-01)
  ├─ snapshot_2  (2026-01-25 incremental)  ◄── cutoff point (last good day)
  ├─ snapshot_3  (2026-01-26 incremental — buggy emails ⚠️)
  ├─ snapshot_4  (2026-01-27 incremental — clean, but past the cutoff)
  │
  ▼ rollback main to snapshot_2
  │
  ├── audit-branch (from snapshot_2)
  │     ├─ snapshot_5  (Jan 26 — replayed from corrected source)
  │     └─ snapshot_6  (Jan 27 — replayed from original source)
  │
  ▼ fast-forward main → audit-branch
  │
  └─ snapshot_6  ✓ published
```

1. **Identify** the last valid snapshot before the cutoff using custom snapshot metadata (`max_ingestion_timestamp`)
2. **Create** an audit branch from that snapshot
3. **Write** the corrected data to the audit branch in isolation
4. **Validate** the branch without touching `main`
5. **Rollback** `main` to the cutoff snapshot
6. **Publish** by fast-forwarding `main` to the audit branch

At no point are concurrent readers on `main` affected.

---

## Project Structure

```
iceberg-wap-incremental-pipeline/
├── pyproject.toml              # Dependencies (uv)
├── marimo_run.py               # Interactive Marimo demo notebook
├── data/
│   ├── initial.csv             # Backfill dataset (2025-10-31)
│   ├── 2026/01/
│   │   ├── 25/incremental.csv  # Clean data
│   │   ├── 26/incremental.csv  # Buggy data (truncated emails ⚠️)
│   │   └── 27/incremental.csv  # Clean data (must be replayed after rollback)
│   └── corrected/2026/01/
│       └── 26/incremental.csv  # Corrected source data for Jan 26
├── src/
│   ├── spark_config.py         # Spark + Iceberg session setup
│   ├── utils_iceberg.py        # Table creation, snapshots, history helpers
│   ├── wap_operations.py       # WAP core: branch, rollback, fast-forward
│   └── utils_py4j.py           # Custom snapshot commit properties via Py4J
```

---

## Getting Started

### Prerequisites

- Python 3.11+
- Java 11+ (required by PySpark — verify with `java -version`)
- [uv](https://github.com/astral-sh/uv)

### Install

```bash
git clone <repo-url>
cd iceberg-wap-incremental-pipeline
uv sync
```

### Run the demo notebook

```bash
uv run marimo edit marimo_run.py
```

This opens the notebook in your browser. Run all cells sequentially to walk through the full WAP scenario. A local Iceberg catalog will be created in `local_catalog/` during execution.

To launch it as a read-only web app instead:

```bash
uv run marimo run marimo_run.py
```

---

## Key Implementation Details

### Custom Snapshot Metadata

Each incremental write attaches a `max_ingestion_timestamp` property to the snapshot via Py4J. This metadata is later used to identify the correct rollback point without relying on wall-clock time:

```python
from src.utils_py4j import run_query_with_commit_properties

run_query_with_commit_properties(
    spark,
    merge_sql,
    {"max_ingestion_timestamp": "2026-01-25T10:30:00"}
)
```

### Finding the Rollback Point

```python
from src.wap_operations import get_latest_ingestion_before_cutoff

snapshot_id, ts = get_latest_ingestion_before_cutoff(
    spark, "test_db", "test_table", cutoff_str="2026-01-26"
)
```

The function reads snapshot summaries from the Iceberg metadata table and returns the latest snapshot whose `max_ingestion_timestamp` is at or before the cutoff.

### Branch Isolation and Publishing

```python
from src.wap_operations import create_audit_branch, fast_forward_branch

# Isolate reprocessing on a branch
create_audit_branch(spark, "test_db", "test_table", "audit-branch", snapshot_id)

# ... write corrected data to audit-branch ...

# Publish atomically
fast_forward_branch(spark, "test_db", "test_table", "main", "audit-branch")
```

---

## When to Use This Pattern

| Scenario | Why WAP helps |
|---|---|
| Incorrect historical data | Reprocess and validate before touching `main` |
| Late-arriving data | Backfill a past window without downtime |
| Pipeline bug fix | Re-run affected days in isolation |
| Regulatory correction | Full audit trail of what changed and when |

---

## Testing

The test suite covers all four source modules with pure unit tests — no Spark session, no JVM, no Iceberg catalog required. Every external dependency (SparkSession, Py4J gateway, DataFrame) is mocked via `unittest.mock`.

```
tests/
├── conftest.py                   # shared fixtures (mock_spark, MockRow)
└── unit/
    ├── test_wap_operations.py    # rollback point logic, branch/rollback/fast-forward SQL
    ├── test_utils_iceberg.py     # MERGE SQL generation, database creation, show helpers
    ├── test_spark_config.py      # catalog path helpers, SparkSession builder config
    └── test_utils_py4j.py        # Py4J gateway calls, Java HashMap population, error handling
```

Run the full suite:

```bash
uv run pytest
```

Run with coverage:

```bash
uv run pytest --cov=src --cov-report=term-missing
```

### Coverage

| Module | Statements | Missed | Coverage |
|---|---|---|---|
| `src/__init__.py` | 1 | 0 | 100% |
| `src/utils_py4j.py` | 25 | 0 | **100%** |
| `src/wap_operations.py` | 27 | 2 | **93%** |
| `src/spark_config.py` | 18 | 3 | **83%** |
| `src/utils_iceberg.py` | 29 | 11 | 62% |
| **Total** | **100** | **16** | **84%** |

The uncovered lines in `utils_iceberg.py` are the `create_iceberg_table`, `show_snapshots`, `show_history`, and `show_refs` functions, which require a live Spark + Iceberg session and are better covered by integration tests.

---

## Resources

- [Apache Iceberg — WAP writes](https://iceberg.apache.org/docs/latest/spark-writes/#write-audit-publish)
- [Apache Iceberg — Branching and tagging](https://iceberg.apache.org/docs/latest/branching/)
- [Marimo documentation](https://docs.marimo.io/)

---

> This project uses a local Hadoop catalog for demo purposes. For production, configure a Glue, Hive, or Nessie catalog in `src/spark_config.py`.
