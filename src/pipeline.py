"""Local, retry-safe AID study case pipeline (Python, DuckDB, Parquet)."""
from __future__ import annotations

import json
import hashlib
import logging
import uuid
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

import duckdb
import pandas as pd
import yaml
from src.validation.schema import inspect_schema

ROOT = Path(__file__).resolve().parents[1]
LOG = logging.getLogger("aid_pipeline")
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")


def _load(source: Path) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    customers = pd.read_excel(source, sheet_name="customers", dtype=str)
    transactions = pd.read_excel(source, sheet_name="transactions", dtype={"amount": str})
    branches = pd.read_excel(source, sheet_name="branches", dtype=str)
    return customers, transactions, branches


def _pick_latest(df: pd.DataFrame, key: str, ts: str | None = None) -> pd.DataFrame:
    """Stable, deterministic resolution: newest update, then source row order."""
    work = df.copy()
    work["_source_order"] = range(len(work))
    if ts and ts in work:
        work[ts] = pd.to_datetime(work[ts], errors="coerce")
        # Missing source timestamps are older/unknown, never more recent than a real update.
        work = work.sort_values([key, ts, "_source_order"], kind="stable", na_position="first")
    else:
        work = work.sort_values([key, "_source_order"], kind="stable")
    return work.drop_duplicates(key, keep="last").drop(columns="_source_order")


def _to_decimal(value: object) -> Decimal | None:
    """Parse monetary values without introducing binary floating-point rounding."""
    if pd.isna(value) or str(value).strip() == "":
        return None
    try:
        return Decimal(str(value).strip())
    except InvalidOperation:
        return None


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _surrogate_key(namespace: str, business_key: str) -> int:
    """Stable positive 63-bit surrogate; collision detection remains mandatory."""
    raw = hashlib.sha256(f"{namespace}:{business_key}".encode("utf-8")).digest()[:8]
    return int.from_bytes(raw, "big") % (2**63 - 1) + 1


def _row_hash(row: dict) -> str:
    normalized = {}
    for key, value in row.items():
        if pd.isna(value):
            normalized[key] = None
        elif isinstance(value, (pd.Timestamp, datetime)):
            normalized[key] = value.date().isoformat() if value.hour == 0 and value.minute == 0 and value.second == 0 else value.isoformat()
        elif hasattr(value, "isoformat"):
            normalized[key] = value.isoformat()
        elif isinstance(value, Decimal):
            normalized[key] = str(value)
        else:
            normalized[key] = value.item() if hasattr(value, "item") else value
    payload = json.dumps(normalized, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _read_state(database: Path) -> dict:
    state = {"hashes": {}, "watermark": None, "fact_ids": set(), "surrogates": {},
             "customer_hashes": {}, "branch_hashes": {}, "date_keys": set(), "legacy_fk": False}
    if not database.exists():
        return state
    con = duckdb.connect(str(database), read_only=True)
    try:
        tables = {row[0] for row in con.execute("SHOW TABLES").fetchall()}
        if "transaction_source_hashes" in tables:
            state["hashes"] = dict(con.execute("SELECT transaction_id, row_hash FROM transaction_source_hashes").fetchall())
        if "pipeline_checkpoints" in tables:
            result = con.execute("SELECT updated_at FROM pipeline_checkpoints WHERE source_name='transactions'").fetchone()
            state["watermark"] = result[0] if result else None
        if "fact_transactions" in tables:
            state["fact_ids"] = {row[0] for row in con.execute("SELECT transaction_id_bk FROM fact_transactions").fetchall()}
            state["legacy_fk"] = any(row[0] == "FOREIGN KEY" for row in con.execute(
                "SELECT constraint_type FROM duckdb_constraints() WHERE table_name='fact_transactions'"
            ).fetchall())
        if "surrogate_key_map" in tables:
            state["surrogates"] = {(namespace, key): sk for namespace, key, sk in
                                    con.execute("SELECT namespace, business_key, surrogate_key FROM surrogate_key_map").fetchall()}
        else:
            if "dim_customers" in tables:
                state["surrogates"].update({("customer", key): sk for key, sk in con.execute("SELECT customer_id, customer_sk FROM dim_customers").fetchall()})
            if "dim_branches" in tables:
                state["surrogates"].update({("branch", key): sk for key, sk in con.execute("SELECT branch_id, branch_sk FROM dim_branches").fetchall()})
        for table, key_column, namespace, state_key, surrogate_column in (
            ("dim_customers", "customer_id", "customer", "customer_hashes", "customer_sk"),
            ("dim_branches", "branch_id", "branch", "branch_hashes", "branch_sk"),
        ):
            if table in tables:
                names = [item[0] for item in con.execute(f"DESCRIBE SELECT * FROM {table}").fetchall()]
                for record in con.execute(f"SELECT * FROM {table}").fetchall():
                    row = dict(zip(names, record))
                    business_key = row[key_column]
                    row.pop(surrogate_column, None)
                    state[state_key][business_key] = _row_hash(row)
        if "dim_date" in tables:
            state["date_keys"] = {row[0] for row in con.execute("SELECT date_sk FROM dim_date").fetchall()}
    finally:
        con.close()
    return state


def _resolve_source(root: Path, config: dict, source: Path | str | None = None) -> Path:
    """Resolve an explicit workbook or discover the only workbook in source_dir."""
    if source is not None:
        return Path(source).resolve()

    configured_file = config.get("source_file")
    if configured_file:
        path = Path(configured_file)
        return (path if path.is_absolute() else root / path).resolve()

    source_dir = Path(config.get("source_dir", "data/raw"))
    source_dir = source_dir if source_dir.is_absolute() else root / source_dir
    source_dir = source_dir.resolve()
    candidates = sorted(
        path for path in source_dir.iterdir()
        if path.is_file()
        and path.suffix.lower() in {".xlsx", ".xlsm"}
        and not path.name.startswith("~$")
    ) if source_dir.is_dir() else []

    if not candidates:
        raise FileNotFoundError(
            f"No Excel workbook found in {source_dir}. Place one .xlsx/.xlsm file there "
            "or set source_file in config/config.yaml."
        )
    if len(candidates) > 1:
        names = ", ".join(path.name for path in candidates)
        raise ValueError(
            f"Multiple Excel workbooks found in {source_dir}: {names}. "
            "Set source_file in config/config.yaml to choose one."
        )
    return candidates[0]


def _upsert_sql(table: str, columns: list[str], key: str) -> str:
    updates = ", ".join(f'"{col}"=excluded."{col}"' for col in columns if col != key)
    return f'INSERT INTO {table} BY NAME SELECT * FROM incoming ON CONFLICT("{key}") DO UPDATE SET {updates}'


def _run(source: Path | str | None = None, root: Path | str | None = None, run_id: str | None = None) -> dict:
    root = Path(root or ROOT).resolve()
    config_path = root / "config/config.yaml"
    config = yaml.safe_load(config_path.read_text(encoding="utf-8")) if config_path.exists() else {}
    source = _resolve_source(root, config, source)
    database = root / config.get("database_file", "data/warehouse.duckdb")
    lookback_days = int(config.get("lookback_days", 7))
    amount_min = Decimal(str(config.get("amount_min", "0.01")))
    accepted_currencies = set(config.get("accepted_currency", ["IDR", "USD"]))
    run_id = run_id or str(uuid.uuid4())
    started = datetime.now(timezone.utc)
    for layer in ("bronze", "silver", "gold"):
        (root / f"data/{layer}").mkdir(parents=True, exist_ok=True)
    c, t, b = _load(source)
    source_hash = _sha256_file(source)
    schema = inspect_schema({"customers": list(c.columns), "transactions": list(t.columns), "branches": list(b.columns)})
    ingest_ts = started.isoformat()
    # Bronze preserves an immutable version of every distinct source file fingerprint.
    for name, frame in (("customers", c), ("transactions", t), ("branches", b)):
        frame = frame.copy()
        frame["_ingested_at"] = ingest_ts
        frame["_source_file"] = source.name
        frame["_source_sha256"] = source_hash
        bronze_path = root / f"data/bronze/{name}_{source_hash[:16]}.parquet"
        if not bronze_path.exists():
            frame.to_parquet(bronze_path, index=False)

    customers = _pick_latest(c, "customer_id")
    transactions = _pick_latest(t, "transaction_id", "updated_at")
    branches = _pick_latest(b, "branch_id")
    customers["registration_date"] = pd.to_datetime(customers.registration_date, errors="coerce")
    customers["birth_date"] = pd.to_datetime(customers.birth_date, errors="coerce")
    branches["opening_date"] = pd.to_datetime(branches.opening_date, errors="coerce")
    transactions["transaction_date"] = pd.to_datetime(transactions.transaction_date, errors="coerce")
    transactions["updated_at"] = pd.to_datetime(transactions.updated_at, errors="coerce")
    transactions["amount"] = transactions.amount.map(_to_decimal)
    database.parent.mkdir(parents=True, exist_ok=True)
    prior_state = _read_state(database)
    transaction_hashes = {
        row["transaction_id"]: _row_hash(row)
        for row in transactions.to_dict(orient="records")
    }
    changed_ids = {key for key, value in transaction_hashes.items() if prior_state["hashes"].get(key) != value}
    if prior_state["watermark"] is None:
        lookback_ids = set(transactions.transaction_id)
    else:
        watermark = pd.Timestamp(prior_state["watermark"])
        cutoff = watermark - pd.Timedelta(days=lookback_days)
        lookback_ids = set(transactions.loc[transactions.updated_at.ge(cutoff), "transaction_id"])
    delta_ids = changed_ids | lookback_ids
    customer_keys, branch_keys = set(customers.customer_id), set(branches.branch_id)
    transactions["dq_reasons"] = ""
    checks = [
        (transactions.amount.isna(), "missing_amount"),
        (transactions.amount.map(lambda x: x is not None and x < amount_min), "below_minimum_amount"),
        (~transactions.currency.isin(accepted_currencies), "unsupported_currency"),
        (~transactions.customer_id.isin(customer_keys), "invalid_customer_fk"),
        (~transactions.branch_id.isin(branch_keys), "invalid_branch_fk"),
        (transactions.transaction_date.isna(), "invalid_transaction_date"),
    ]
    for mask, reason in checks:
        transactions.loc[mask, "dq_reasons"] = transactions.loc[mask, "dq_reasons"].map(lambda x: f"{x}|{reason}" if x else reason)
    transactions["dq_status"] = transactions.dq_reasons.map(lambda x: "valid" if not x else "quarantined")
    valid = transactions[transactions.dq_status.eq("valid")].copy()
    # Conformed active dims prevent multiplying fact rows; invalid FKs are quarantined.
    active_customers = customers[customers.customer_status.eq("ACTIVE")].copy()
    active_branches = branches[branches.branch_status.eq("ACTIVE")].copy()
    valid = valid[valid.customer_id.isin(active_customers.customer_id) & valid.branch_id.isin(active_branches.branch_id)].copy()
    # Exclude inactive customer/branch from analytics with explicit quarantine reasons.
    valid = valid.merge(active_customers[["customer_id"]], on="customer_id", validate="many_to_one")
    valid = valid.merge(active_branches[["branch_id"]], on="branch_id", validate="many_to_one")

    # Gold star schema. Existing surrogate assignments persist; new keys use stable hashes.
    all_customer_keys = set(customers.customer_id)
    all_branch_keys = set(branches.branch_id)
    surrogate_map = dict(prior_state["surrogates"])
    for key in all_customer_keys:
        surrogate_map.setdefault(("customer", key), _surrogate_key("customer", key))
    for key in all_branch_keys:
        surrogate_map.setdefault(("branch", key), _surrogate_key("branch", key))
    customer_sk = {key: surrogate_map[("customer", key)] for key in all_customer_keys}
    branch_sk = {key: surrogate_map[("branch", key)] for key in all_branch_keys}
    if len(set(customer_sk.values())) != len(customer_sk) or len(set(branch_sk.values())) != len(branch_sk):
        raise AssertionError("Surrogate-key collision detected")
    dim_customer = active_customers.sort_values("customer_id").drop_duplicates("customer_id").reset_index(drop=True)
    dim_customer.insert(0, "customer_sk", dim_customer.customer_id.map(customer_sk))
    dim_branch = active_branches.sort_values("branch_id").drop_duplicates("branch_id").reset_index(drop=True)
    dim_branch.insert(0, "branch_sk", dim_branch.branch_id.map(branch_sk))
    current_customer_hashes = {row["customer_id"]: _row_hash({k: v for k, v in row.items() if k != "customer_sk"})
                               for row in dim_customer.to_dict(orient="records")}
    current_branch_hashes = {row["branch_id"]: _row_hash({k: v for k, v in row.items() if k != "branch_sk"})
                             for row in dim_branch.to_dict(orient="records")}
    changed_customer_ids = {key for key in set(prior_state["customer_hashes"]) | set(current_customer_hashes)
                            if prior_state["customer_hashes"].get(key) != current_customer_hashes.get(key)}
    changed_branch_ids = {key for key in set(prior_state["branch_hashes"]) | set(current_branch_hashes)
                          if prior_state["branch_hashes"].get(key) != current_branch_hashes.get(key)}
    dates = pd.DataFrame({"date": pd.date_range(valid.transaction_date.min().normalize(), valid.transaction_date.max().normalize(), freq="D")}) if len(valid) else pd.DataFrame({"date": pd.to_datetime([])})
    dates.insert(0, "date_sk", dates.date.dt.strftime("%Y%m%d").astype("int64") if len(dates) else pd.Series(dtype="int64"))
    fact = valid.merge(dim_customer[["customer_id", "customer_sk"]], on="customer_id", validate="many_to_one")
    fact = fact.merge(dim_branch[["branch_id", "branch_sk"]], on="branch_id", validate="many_to_one")
    fact["date_sk"] = pd.to_datetime(fact.transaction_date).dt.strftime("%Y%m%d").astype("int64")
    # Currency remains part of the measure grain; no unsupported FX conversion.
    fact = fact.rename(columns={"transaction_id": "transaction_id_bk"})
    fact = fact[["transaction_id_bk", "customer_sk", "branch_sk", "date_sk", "transaction_date",
                 "amount", "currency", "transaction_status", "payment_method", "channel",
                 "updated_at", "merchant_category", "device_type", "fraud_flag", "promo_code"]]
    if fact.transaction_id_bk.duplicated().any():
        raise AssertionError("Fact grain violation: duplicate transaction_id_bk after validated dimension joins")
    fact_ids = set(fact.transaction_id_bk)
    newly_accepted_ids = fact_ids - prior_state["fact_ids"]
    impacted_by_dimension_ids = set(transactions.loc[
        transactions.customer_id.isin(changed_customer_ids) | transactions.branch_id.isin(changed_branch_ids),
        "transaction_id",
    ])
    fact_delta_ids = (delta_ids & fact_ids) | newly_accepted_ids | (impacted_by_dimension_ids & fact_ids)
    if prior_state["legacy_fk"]:
        fact_delta_ids = fact_ids  # One-time rebuild while migrating from the earlier FK DDL.
    fact_delta = fact[fact.transaction_id_bk.isin(fact_delta_ids)].copy()
    changed_customer_dimension = dim_customer[dim_customer.customer_id.isin(changed_customer_ids)].copy()
    changed_branch_dimension = dim_branch[dim_branch.branch_id.isin(changed_branch_ids)].copy()
    new_date_dimension = dates[~dates.date_sk.isin(prior_state["date_keys"])].copy()
    silver = transactions.copy()
    # A full file scan is the reconciliation safety net for this Excel adapter; changed rows
    # and the configured updated_at overlap alone are merged into DuckDB Gold.
    late_count = None
    for name, frame in (("customers", customers), ("transactions", silver), ("branches", branches)):
        frame.to_parquet(root / f"data/silver/{name}.parquet", index=False)
    quarantine = transactions[transactions.dq_status.eq("quarantined")].copy()
    # Include otherwise valid transactions excluded by the active-master reporting policy.
    inactive_customer_ids = set(customers.loc[customers.customer_status.ne("ACTIVE"), "customer_id"])
    inactive_branch_ids = set(branches.loc[branches.branch_status.ne("ACTIVE"), "branch_id"])
    inactive_c_all = transactions.customer_id.isin(inactive_customer_ids)
    inactive_b_all = transactions.branch_id.isin(inactive_branch_ids)
    inactive_mask = inactive_c_all | inactive_b_all
    inactive_rows = transactions.loc[inactive_mask & ~transactions.transaction_id.isin(quarantine.transaction_id)].copy()
    inactive_rows["dq_status"] = "quarantined"
    inactive_rows["dq_reasons"] = ""
    inactive_rows.loc[inactive_rows.customer_id.isin(inactive_customer_ids), "dq_reasons"] += "inactive_customer|"
    inactive_rows.loc[inactive_rows.branch_id.isin(inactive_branch_ids), "dq_reasons"] += "inactive_branch|"
    quarantine = pd.concat([quarantine, inactive_rows], ignore_index=True)
    inactive_c = quarantine.customer_id.isin(inactive_customer_ids)
    inactive_b = quarantine.branch_id.isin(inactive_branch_ids)
    quarantine.loc[inactive_c & ~quarantine.dq_reasons.str.contains("inactive_customer", na=False), "dq_reasons"] += "|inactive_customer"
    quarantine.loc[inactive_b & ~quarantine.dq_reasons.str.contains("inactive_branch", na=False), "dq_reasons"] += "|inactive_branch"
    quarantine["dq_reasons"] = quarantine.dq_reasons.str.strip("|")
    quarantine.to_parquet(root / "data/silver/quarantine.parquet", index=False)
    fact_ids = set(fact.transaction_id_bk)
    rejected_ids = set(quarantine.transaction_id)
    canonical_ids = set(transactions.transaction_id)
    unclassified_ids = canonical_ids - fact_ids - rejected_ids
    multiply_classified = fact_ids & rejected_ids
    if unclassified_ids or multiply_classified or fact_ids | rejected_ids != canonical_ids:
        raise AssertionError(
            f"Transaction reconciliation failed: unclassified={len(unclassified_ids)}, "
            f"both_accepted_and_rejected={len(multiply_classified)}"
        )
    for name, frame in (("dim_customers", dim_customer), ("dim_branches", dim_branch), ("dim_date", dates), ("fact_transactions", fact)):
        frame.to_parquet(root / f"data/gold/{name}.parquet", index=False)
    reconciliation = {
        "canonical_transaction_ids": len(canonical_ids), "accepted_fact_rows": len(fact_ids),
        "quarantined_rows": len(rejected_ids), "unclassified_rows": len(unclassified_ids),
        "overlapping_accepted_and_rejected": len(multiply_classified), "passed": True,
    }
    surrogate_frame = pd.DataFrame(
        [(ns, key, sk) for (ns, key), sk in surrogate_map.items()],
        columns=["namespace", "business_key", "surrogate_key"],
    )
    source_hash_frame = pd.DataFrame(
        [(key, value) for key, value in transaction_hashes.items()],
        columns=["transaction_id", "row_hash"],
    )
    metrics = {
        "run_id": run_id, "started_at": started.isoformat(), "finished_at": None,
        "source_file": source.name, "source_rows": {"customers": len(c), "transactions": len(t), "branches": len(b)},
        "source_sha256": source_hash, "source_size_bytes": source.stat().st_size,
        "schema_version": schema["schema_version"], "schema_additional_columns": json.dumps(schema["extra_columns"]),
        "deduplicated_rows": {"customers": len(customers), "transactions": len(transactions), "branches": len(branches)},
        "duplicate_customer_ids": int(c.customer_id.duplicated(keep=False).sum()),
        "duplicate_transaction_ids": int(t.transaction_id.duplicated(keep=False).sum()),
        "quarantined_transactions": len(quarantine), "gold_fact_rows": len(fact),
        "changed_source_transactions": len(changed_ids), "lookback_transactions": len(lookback_ids),
        "changed_customer_dimensions": len(changed_customer_ids), "changed_branch_dimensions": len(changed_branch_ids),
        "gold_rows_upserted": len(fact_delta), "lookback_days": lookback_days,
        "gold_schema_migration_rebuild": prior_state["legacy_fk"],
        "watermark_before": prior_state["watermark"],
        "watermark_after": None,
        "reconciliation": json.dumps(reconciliation),
        "inactive_branch_transaction_rows": int(transactions.branch_id.isin(branches.loc[branches.branch_status.ne("ACTIVE"), "branch_id"]).sum()),
        "late_rows_observed": late_count,
        "latest_source_updated_at": str(transactions.updated_at.max()),
        "latest_gold_transaction_at": str(fact.transaction_date.max()) if len(fact) else None,
        "processing_latency_seconds": (datetime.now(timezone.utc) - started).total_seconds(),
        "success": True,
    }
    db = duckdb.connect(str(database))
    try:
        db.execute("BEGIN TRANSACTION")
        # Bootstrap once; subsequent batches MERGE into constrained targets.
        if prior_state["legacy_fk"]:
            db.execute("DROP TABLE fact_transactions")
        db.execute((root / "sql/ddl/schema.sql").read_text(encoding="utf-8"))
        db.register("accepted_fact_keys", pd.DataFrame({"transaction_id_bk": list(fact_ids)}))
        db.execute("DELETE FROM fact_transactions WHERE transaction_id_bk NOT IN (SELECT transaction_id_bk FROM accepted_fact_keys)")
        db.unregister("accepted_fact_keys")
        db.register("changed_customer_keys", changed_customer_dimension[["customer_sk"]])
        db.execute("DELETE FROM fact_transactions WHERE customer_sk IN (SELECT customer_sk FROM changed_customer_keys)")
        db.unregister("changed_customer_keys")
        db.register("changed_branch_keys", changed_branch_dimension[["branch_sk"]])
        db.execute("DELETE FROM fact_transactions WHERE branch_sk IN (SELECT branch_sk FROM changed_branch_keys)")
        db.unregister("changed_branch_keys")
        db.register("incoming_map", surrogate_frame)
        db.execute("INSERT INTO surrogate_key_map BY NAME SELECT * FROM incoming_map ON CONFLICT(namespace, business_key) DO UPDATE SET surrogate_key=excluded.surrogate_key")
        db.unregister("incoming_map")
        for table, current_frame, merge_frame, business_key in (
            ("dim_customers", dim_customer, changed_customer_dimension, "customer_id"),
            ("dim_branches", dim_branch, changed_branch_dimension, "branch_id"),
            ("dim_date", dates, new_date_dimension, "date_sk"),
        ):
            db.register("current_keys", current_frame[[business_key]])
            db.execute(f"DELETE FROM {table} WHERE {business_key} NOT IN (SELECT {business_key} FROM current_keys)")
            db.unregister("current_keys")
            db.register("incoming", merge_frame)
            if len(merge_frame):
                db.execute(_upsert_sql(table, list(merge_frame.columns), merge_frame.columns[0]))
            db.unregister("incoming")
        if len(fact_delta):
            db.register("incoming", fact_delta)
            db.execute(_upsert_sql("fact_transactions", list(fact_delta.columns), "transaction_id_bk"))
            db.unregister("incoming")
        db.register("incoming_hashes", source_hash_frame)
        db.execute("DELETE FROM transaction_source_hashes WHERE transaction_id NOT IN (SELECT transaction_id FROM incoming_hashes)")
        if len(source_hash_frame):
            db.execute("INSERT INTO transaction_source_hashes BY NAME SELECT * FROM incoming_hashes ON CONFLICT(transaction_id) DO UPDATE SET row_hash=excluded.row_hash")
        db.unregister("incoming_hashes")
        latest_watermark = transactions.updated_at.max()
        if pd.isna(latest_watermark):
            latest_watermark = prior_state["watermark"]
        elif prior_state["watermark"] is not None:
            latest_watermark = max(pd.Timestamp(latest_watermark), pd.Timestamp(prior_state["watermark"]))
        metrics["watermark_after"] = str(latest_watermark) if latest_watermark is not None else None
        checkpoint = pd.DataFrame([{
            "source_name": "transactions", "updated_at": latest_watermark,
            "source_sha256": source_hash, "committed_run_id": run_id,
            "committed_at": datetime.now(timezone.utc).replace(tzinfo=None),
        }])
        db.register("incoming_checkpoint", checkpoint)
        db.execute("INSERT INTO pipeline_checkpoints BY NAME SELECT * FROM incoming_checkpoint ON CONFLICT(source_name) DO UPDATE SET updated_at=excluded.updated_at, source_sha256=excluded.source_sha256, committed_run_id=excluded.committed_run_id, committed_at=excluded.committed_at")
        db.unregister("incoming_checkpoint")
        integrity = db.execute("""
            SELECT
              (SELECT count(*) FROM fact_transactions f LEFT JOIN dim_customers d USING(customer_sk) WHERE d.customer_sk IS NULL),
              (SELECT count(*) FROM fact_transactions f LEFT JOIN dim_branches d USING(branch_sk) WHERE d.branch_sk IS NULL),
              (SELECT count(*) FROM fact_transactions f LEFT JOIN dim_date d USING(date_sk) WHERE d.date_sk IS NULL),
              (SELECT count(*) FROM fact_transactions WHERE amount <= 0)
        """).fetchall()[0]
        if any(integrity):
            raise AssertionError(f"Gold integrity checks failed before commit: {integrity}")
        metrics["finished_at"] = datetime.now(timezone.utc).isoformat()
        metrics["processing_latency_seconds"] = (datetime.now(timezone.utc) - started).total_seconds()
        audit_frame = pd.DataFrame([metrics])
        for watermark_column in ("watermark_before", "watermark_after"):
            audit_frame[watermark_column] = pd.to_datetime(audit_frame[watermark_column], errors="coerce")
        db.register("incoming_run", audit_frame)
        db.execute("CREATE TABLE IF NOT EXISTS pipeline_runs AS SELECT * FROM incoming_run WHERE FALSE")
        old_columns = {row[1] for row in db.execute("PRAGMA table_info('pipeline_runs')").fetchall()}
        new_info = db.execute("DESCRIBE SELECT * FROM incoming_run").fetchall()
        for col, dtype, *_ in new_info:
            if col not in old_columns:
                db.execute(f'ALTER TABLE pipeline_runs ADD COLUMN "{col}" {dtype}')
        common = [row[0] for row in new_info]
        columns = ", ".join(f'"{col}"' for col in common)
        db.execute(f"INSERT INTO pipeline_runs ({columns}) SELECT {columns} FROM incoming_run")
        db.unregister("incoming_run")
        # A run ID is the idempotency key for audit writes too.
        db.execute("DELETE FROM pipeline_runs WHERE rowid NOT IN (SELECT min(rowid) FROM pipeline_runs GROUP BY run_id)")
        db.execute("COMMIT")
    except Exception:
        db.execute("ROLLBACK")
        raise
    finally:
        db.close()
    (root / "data/gold" / f"run_{run_id}.json").write_text(json.dumps(metrics, indent=2, default=str), encoding="utf-8")
    (root / "data/gold" / "latest_run.json").write_text(json.dumps(metrics, indent=2, default=str), encoding="utf-8")
    LOG.info("Pipeline complete run_id=%s source=%s gold=%s quarantine=%s", run_id, len(t), len(fact), len(quarantine))
    return metrics


def run(source: Path | str | None = None, root: Path | str | None = None) -> dict:
    """Record an observable failure marker, then re-raise for orchestration retry."""
    resolved_root = Path(root or ROOT).resolve()
    run_id = str(uuid.uuid4())
    try:
        return _run(source, resolved_root, run_id)
    except Exception as exc:
        failure = {
            "run_id": run_id, "failed_at": datetime.now(timezone.utc).isoformat(),
            "source_file": Path(source).name if source is not None else None,
            "success": False, "error_type": type(exc).__name__, "error_message": str(exc),
        }
        try:
            target = resolved_root / "data/gold"
            target.mkdir(parents=True, exist_ok=True)
            (target / f"failure_{failure['run_id']}.json").write_text(json.dumps(failure, indent=2), encoding="utf-8")
            (target / "latest_failure.json").write_text(json.dumps(failure, indent=2), encoding="utf-8")
        except OSError:
            LOG.exception("Could not persist failure marker")
        LOG.exception("Pipeline failed run_id=%s", failure["run_id"])
        raise


if __name__ == "__main__":
    run()
