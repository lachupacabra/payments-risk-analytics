"""PaySim acquisition, deterministic demo generation, validation, and bronze publishing."""

from __future__ import annotations

import hashlib
import json
import shutil
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

import duckdb
import kagglehub
import numpy as np
import pandas as pd

from payments_risk.config import PipelineSettings

Mode = Literal["demo", "full"]
PAYSIM_HANDLE = "ealaxi/paysim1/versions/2"
EXPECTED_FULL_ROWS = 6_362_620
EXPECTED_COLUMNS = {
    "step",
    "type",
    "amount",
    "nameOrig",
    "oldbalanceOrg",
    "newbalanceOrig",
    "nameDest",
    "oldbalanceDest",
    "newbalanceDest",
    "isFraud",
    "isFlaggedFraud",
}
TRANSACTION_TYPES = {"CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"}


@dataclass(frozen=True)
class IngestionManifest:
    """Evidence captured for every bronze publication."""

    mode: Mode
    dataset_handle: str
    source_file: str
    source_sha256: str
    source_rows: int
    bronze_rows: int
    min_step: int
    max_step: int
    partition_count: int
    ingested_at: str


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    """Return a streaming SHA-256 digest without loading the dataset in memory."""
    digest = hashlib.sha256()
    with path.open("rb") as file_handle:
        while chunk := file_handle.read(chunk_size):
            digest.update(chunk)
    return digest.hexdigest()


def generate_demo_csv(settings: PipelineSettings) -> Path:
    """Generate deterministic PaySim-shaped data with normal and risky behavior."""
    settings.ensure_directories()
    output = settings.raw_dir / "demo" / "paysim_demo.csv"
    output.parent.mkdir(parents=True, exist_ok=True)

    rng = np.random.default_rng(settings.demo_seed)
    rows = settings.demo_rows
    customer_ids = np.array([f"C{1_000_000_000 + i}" for i in range(max(1_500, rows // 8))])
    merchant_ids = np.array([f"M{2_000_000_000 + i}" for i in range(max(250, rows // 80))])

    steps = np.sort(rng.integers(1, 745, size=rows, dtype=np.int32))
    transaction_types = rng.choice(
        np.array(["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"]),
        size=rows,
        p=[0.18, 0.22, 0.08, 0.40, 0.12],
    )
    amounts = np.round(rng.lognormal(mean=8.1, sigma=1.25, size=rows), 2)
    origins = rng.choice(customer_ids, size=rows)
    destinations = rng.choice(customer_ids, size=rows)
    payment_mask = transaction_types == "PAYMENT"
    destinations[payment_mask] = rng.choice(merchant_ids, size=int(payment_mask.sum()))

    # Inject deterministic fraud/risk patterns so all modeled controls have useful examples.
    fraud_count = max(40, rows // 250)
    fraud_indices = np.linspace(100, rows - 2, fraud_count, dtype=int)
    transaction_types[fraud_indices] = "TRANSFER"
    amounts[fraud_indices] = rng.uniform(210_000, 900_000, size=fraud_count).round(2)

    # Every other fraud receives a matching prior inbound event, creating rapid outflow.
    paired = fraud_indices[1::2]
    prior = paired - 1
    transaction_types[prior] = "TRANSFER"
    steps[prior] = np.maximum(1, steps[paired] - 1)
    origins[paired] = destinations[prior]
    amounts[prior] = (amounts[paired] * rng.uniform(0.85, 1.05, size=len(paired))).round(2)

    # Add origin velocity and destination fan-in clusters.
    for start in range(500, min(rows - 12, 5_000), 500):
        steps[start : start + 8] = steps[start]
        origins[start : start + 4] = origins[start]
        destinations[start + 4 : start + 8] = destinations[start + 4]

    old_origin = rng.uniform(0, 1_000_000, size=rows).round(2)
    old_destination = rng.uniform(0, 1_000_000, size=rows).round(2)
    new_origin = np.maximum(0, old_origin - amounts).round(2)
    new_destination = (old_destination + amounts).round(2)
    is_fraud = np.zeros(rows, dtype=np.int8)
    is_fraud[fraud_indices] = 1
    is_flagged = ((transaction_types == "TRANSFER") & (amounts >= 200_000)).astype(np.int8)

    frame = pd.DataFrame(
        {
            "step": steps,
            "type": transaction_types,
            "amount": amounts,
            "nameOrig": origins,
            "oldbalanceOrg": old_origin,
            "newbalanceOrig": new_origin,
            "nameDest": destinations,
            "oldbalanceDest": old_destination,
            "newbalanceDest": new_destination,
            "isFraud": is_fraud,
            "isFlaggedFraud": is_flagged,
        }
    ).sort_values(["step"], kind="stable")
    frame.to_csv(output, index=False)
    return output


def download_paysim(settings: PipelineSettings) -> Path:
    """Download the pinned, complete PaySim v2 dataset through KaggleHub."""
    destination = settings.raw_dir / "paysim_v2"
    destination.mkdir(parents=True, exist_ok=True)
    resolved = Path(kagglehub.dataset_download(PAYSIM_HANDLE, output_dir=str(destination)))
    search_root = resolved if resolved.is_dir() else resolved.parent
    candidates = sorted(search_root.rglob("*.csv"))
    if not candidates:
        candidates = sorted(destination.rglob("*.csv"))
    if len(candidates) != 1:
        raise RuntimeError(f"Expected one PaySim CSV, found {len(candidates)} under {destination}")
    return candidates[0]


def validate_source(
    connection: duckdb.DuckDBPyConnection, csv_path: Path, mode: Mode
) -> dict[str, int]:
    """Validate the source contract before any bronze files are replaced."""
    columns = {
        row[0]
        for row in connection.execute(
            "DESCRIBE SELECT * FROM read_csv_auto(?, header = true)", [str(csv_path)]
        ).fetchall()
    }
    missing = EXPECTED_COLUMNS - columns
    unexpected = columns - EXPECTED_COLUMNS
    if missing or unexpected:
        raise ValueError(
            f"PaySim schema mismatch; missing={sorted(missing)}, unexpected={sorted(unexpected)}"
        )

    stats = connection.execute(
        """
        SELECT
            count(*)::BIGINT AS row_count,
            count(*) FILTER (WHERE step IS NULL OR type IS NULL OR amount IS NULL
                OR nameOrig IS NULL OR nameDest IS NULL OR isFraud IS NULL)::BIGINT AS null_count,
            count(*) FILTER (WHERE amount < 0)::BIGINT AS negative_amount_count,
            count(*) FILTER (WHERE upper(replace(type, '-', '_')) NOT IN
                ('CASH_IN', 'CASH_OUT', 'DEBIT', 'PAYMENT', 'TRANSFER'))::BIGINT AS invalid_type_count,
            min(step)::INTEGER AS min_step,
            max(step)::INTEGER AS max_step
        FROM read_csv_auto(?, header = true)
        """,
        [str(csv_path)],
    ).fetchone()
    assert stats is not None
    result = {
        "row_count": int(stats[0]),
        "null_count": int(stats[1]),
        "negative_amount_count": int(stats[2]),
        "invalid_type_count": int(stats[3]),
        "min_step": int(stats[4]),
        "max_step": int(stats[5]),
    }
    failures = {
        key: result[key]
        for key in ("null_count", "negative_amount_count", "invalid_type_count")
        if result[key]
    }
    if failures:
        raise ValueError(f"PaySim source validation failed: {failures}")
    if mode == "full" and result["row_count"] != EXPECTED_FULL_ROWS:
        raise ValueError(
            f"Pinned PaySim row-count mismatch: {result['row_count']:,} != {EXPECTED_FULL_ROWS:,}"
        )
    return result


def publish_bronze(settings: PipelineSettings, csv_path: Path, mode: Mode) -> IngestionManifest:
    """Atomically replace partitioned bronze data and register DuckDB sources."""
    settings.ensure_directories()
    ingested_at = datetime.now(UTC).replace(microsecond=0)
    temp_dir = settings.bronze_dir.with_name(f"{settings.bronze_dir.name}_tmp")
    shutil.rmtree(temp_dir, ignore_errors=True)
    temp_dir.mkdir(parents=True)

    with duckdb.connect(str(settings.warehouse_path)) as connection:
        stats = validate_source(connection, csv_path, mode)
        connection.execute(
            """
            CREATE OR REPLACE TEMP TABLE normalized_transactions AS
            WITH source AS (
                SELECT row_number() OVER ()::BIGINT AS source_row_number, *
                FROM read_csv_auto(?, header = true)
            )
            SELECT
                md5(concat_ws('|', source_row_number::VARCHAR, step::VARCHAR, type,
                    amount::VARCHAR, nameOrig, nameDest)) AS transaction_id,
                source_row_number,
                step::INTEGER AS step,
                upper(replace(type, '-', '_'))::VARCHAR AS transaction_type,
                amount::DOUBLE AS amount,
                nameOrig::VARCHAR AS origin_customer_id,
                oldbalanceOrg::DOUBLE AS origin_opening_balance,
                newbalanceOrig::DOUBLE AS origin_closing_balance,
                nameDest::VARCHAR AS destination_customer_id,
                oldbalanceDest::DOUBLE AS destination_opening_balance,
                newbalanceDest::DOUBLE AS destination_closing_balance,
                isFraud::BOOLEAN AS is_fraud,
                isFlaggedFraud::BOOLEAN AS is_source_flagged_fraud,
                TIMESTAMP '2024-01-01 00:00:00' + step * INTERVAL '1 hour' AS event_ts,
                CAST(TIMESTAMP '2024-01-01 00:00:00' + step * INTERVAL '1 hour' AS DATE) AS event_date,
                ?::TIMESTAMPTZ AS ingested_at,
                ?::VARCHAR AS source_file,
                ?::VARCHAR AS dataset_version
            FROM source
            """,
            [str(csv_path), ingested_at, csv_path.name, "demo" if mode == "demo" else "2"],
        )
        connection.execute(
            f"""
            COPY normalized_transactions TO '{temp_dir.as_posix()}' (
                FORMAT PARQUET,
                COMPRESSION ZSTD,
                PARTITION_BY (event_date),
                OVERWRITE_OR_IGNORE TRUE
            )
            """
        )

    backup_dir = settings.bronze_dir.with_name(f"{settings.bronze_dir.name}_previous")
    shutil.rmtree(backup_dir, ignore_errors=True)
    if settings.bronze_dir.exists():
        settings.bronze_dir.rename(backup_dir)
    temp_dir.rename(settings.bronze_dir)
    shutil.rmtree(backup_dir, ignore_errors=True)

    partitions = len(list(settings.bronze_dir.glob("event_date=*")))
    digest = sha256_file(csv_path)
    manifest = IngestionManifest(
        mode=mode,
        dataset_handle="generated-demo" if mode == "demo" else PAYSIM_HANDLE,
        source_file=csv_path.name,
        source_sha256=digest,
        source_rows=stats["row_count"],
        bronze_rows=stats["row_count"],
        min_step=stats["min_step"],
        max_step=stats["max_step"],
        partition_count=partitions,
        ingested_at=ingested_at.isoformat(),
    )

    manifest_path = settings.manifests_dir / "latest_ingestion.json"
    manifest_path.write_text(json.dumps(asdict(manifest), indent=2) + "\n", encoding="utf-8")

    parquet_glob = (settings.bronze_dir / "**" / "*.parquet").as_posix().replace("'", "''")
    with duckdb.connect(str(settings.warehouse_path)) as connection:
        connection.execute("CREATE SCHEMA IF NOT EXISTS bronze")
        connection.execute("CREATE SCHEMA IF NOT EXISTS ops")
        connection.execute(
            f"""
            CREATE OR REPLACE VIEW bronze.transactions AS
            SELECT * FROM read_parquet('{parquet_glob}', hive_partitioning = true)
            """
        )
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS ops.ingestion_runs (
                mode VARCHAR,
                dataset_handle VARCHAR,
                source_file VARCHAR,
                source_sha256 VARCHAR,
                source_rows BIGINT,
                bronze_rows BIGINT,
                min_step INTEGER,
                max_step INTEGER,
                partition_count INTEGER,
                ingested_at TIMESTAMPTZ
            )
            """
        )
        connection.execute(
            "INSERT INTO ops.ingestion_runs VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            list(asdict(manifest).values()),
        )
        connection.execute(
            """
            CREATE OR REPLACE VIEW bronze.ingestion_manifest AS
            SELECT * FROM ops.ingestion_runs QUALIFY row_number() OVER (ORDER BY ingested_at DESC) = 1
            """
        )
    return manifest


def ingest(settings: PipelineSettings, mode: Mode) -> IngestionManifest:
    """Acquire and publish either deterministic demo data or complete PaySim data."""
    csv_path = generate_demo_csv(settings) if mode == "demo" else download_paysim(settings)
    return publish_bronze(settings, csv_path, mode)
