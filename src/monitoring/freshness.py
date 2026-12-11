"""Simple local freshness/SLO report based on a pipeline run JSON document."""
from datetime import datetime, timezone
from pathlib import Path
import json

def freshness_report(run_file: str | Path, now: datetime | None = None, sla_minutes: int = 120) -> dict:
    metrics = json.loads(Path(run_file).read_text(encoding="utf-8"))
    now = now or datetime.now(timezone.utc)
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    finished = datetime.fromisoformat(metrics["finished_at"])
    if finished.tzinfo is None:
        finished = finished.replace(tzinfo=timezone.utc)
    age_minutes = (now - finished).total_seconds() / 60
    source_time = datetime.fromisoformat(str(metrics["latest_source_updated_at"])) if metrics.get("latest_source_updated_at") else None
    if source_time and source_time.tzinfo is None:
        source_time = source_time.replace(tzinfo=timezone.utc)
    source_age = (now - source_time).total_seconds() / 60 if source_time else None
    failure_file = Path(run_file).with_name("latest_failure.json")
    newer_failure = False
    if failure_file.exists():
        failure = json.loads(failure_file.read_text(encoding="utf-8"))
        failure_time = datetime.fromisoformat(failure["failed_at"])
        if failure_time.tzinfo is None:
            failure_time = failure_time.replace(tzinfo=timezone.utc)
        newer_failure = failure_time > finished
    pipeline_stale = age_minutes > sla_minutes or newer_failure
    source_stale = source_age is None or source_age > sla_minutes
    status = "PIPELINE_FAILED" if newer_failure else "PIPELINE_STALE" if pipeline_stale else "SOURCE_STALE" if source_stale else "OK"
    return {"last_success_at": metrics["finished_at"], "run_age_minutes": round(age_minutes, 2),
            "source_updated_at": metrics.get("latest_source_updated_at"),
            "source_update_age_minutes": round(source_age, 2) if source_age is not None else None,
            "target_event_at": metrics.get("latest_gold_transaction_at"),
            "processing_seconds": metrics.get("processing_latency_seconds"),
            "failed_records": metrics.get("quarantined_transactions", 0),
            "sla_minutes": sla_minutes, "status": status}
