"""Schema contract with additive-column tolerance and breaking-change failure."""
from __future__ import annotations
import hashlib
import json

REQUIRED = {
    "customers": {"customer_id", "customer_name", "customer_status"},
    "transactions": {"transaction_id", "customer_id", "branch_id", "transaction_date", "amount", "updated_at", "currency"},
    "branches": {"branch_id", "branch_status"},
}
KNOWN = {
    "customers": {"customer_id", "customer_name", "city", "registration_date", "customer_status", "customer_segment", "email", "phone_number", "birth_date", "occupation", "income_band", "kyc_status"},
    "transactions": {"transaction_id", "customer_id", "branch_id", "transaction_date", "amount", "payment_method", "transaction_status", "channel", "updated_at", "merchant_category", "device_type", "currency", "fraud_flag", "promo_code"},
    "branches": {"branch_id", "branch_name", "region", "branch_status", "branch_type", "opening_date", "manager_name", "city"},
}

def inspect_schema(sheets: dict[str, list[str]]) -> dict:
    missing = {name: sorted(REQUIRED[name] - set(sheets.get(name, []))) for name in REQUIRED}
    missing = {k: v for k, v in missing.items() if v}
    if missing:
        raise ValueError(f"Breaking schema change; missing required columns: {missing}")
    canonical = json.dumps({k: sorted(v) for k, v in sorted(sheets.items())}, separators=(",", ":"))
    return {"schema_version": hashlib.sha256(canonical.encode()).hexdigest()[:12],
            "extra_columns": {k: sorted(set(v) - KNOWN[k]) for k, v in sheets.items()}}
