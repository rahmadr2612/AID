-- Matches the local pipeline's Gold projection. Grain: one source transaction ID.
CREATE TABLE IF NOT EXISTS dim_customers (
  customer_sk BIGINT PRIMARY KEY, customer_id VARCHAR UNIQUE NOT NULL,
  customer_name VARCHAR, city VARCHAR, registration_date DATE, customer_status VARCHAR,
  customer_segment VARCHAR, email VARCHAR, phone_number VARCHAR, birth_date DATE,
  occupation VARCHAR, income_band VARCHAR, kyc_status VARCHAR
);
CREATE TABLE IF NOT EXISTS dim_branches (
  branch_sk BIGINT PRIMARY KEY, branch_id VARCHAR UNIQUE NOT NULL,
  branch_name VARCHAR, region VARCHAR, branch_status VARCHAR, branch_type VARCHAR,
  opening_date DATE, manager_name VARCHAR, city VARCHAR
);
CREATE TABLE IF NOT EXISTS dim_date (date_sk BIGINT PRIMARY KEY, date DATE UNIQUE NOT NULL);
CREATE TABLE IF NOT EXISTS fact_transactions (
  -- Logical FKs are checked before commit in src/pipeline.py. DuckDB's FK update
  -- restrictions prevent an incremental Type 1 dimension refresh with dependent facts.
  transaction_id_bk VARCHAR PRIMARY KEY, customer_sk BIGINT NOT NULL,
  branch_sk BIGINT NOT NULL, date_sk BIGINT NOT NULL,
  transaction_date TIMESTAMP NOT NULL, amount DECIMAL(18,2) NOT NULL CHECK (amount >= 0.01),
  currency VARCHAR NOT NULL, transaction_status VARCHAR, payment_method VARCHAR, channel VARCHAR,
  updated_at TIMESTAMP, merchant_category VARCHAR, device_type VARCHAR, fraud_flag VARCHAR, promo_code VARCHAR
);
CREATE INDEX IF NOT EXISTS idx_fact_date ON fact_transactions(date_sk);
CREATE INDEX IF NOT EXISTS idx_fact_customer ON fact_transactions(customer_sk);
CREATE TABLE IF NOT EXISTS transaction_source_hashes (
  transaction_id VARCHAR PRIMARY KEY, row_hash VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS pipeline_checkpoints (
  source_name VARCHAR PRIMARY KEY, updated_at TIMESTAMP, source_sha256 VARCHAR NOT NULL,
  committed_run_id VARCHAR NOT NULL, committed_at TIMESTAMP NOT NULL
);
CREATE TABLE IF NOT EXISTS surrogate_key_map (
  namespace VARCHAR NOT NULL, business_key VARCHAR NOT NULL, surrogate_key BIGINT NOT NULL,
  PRIMARY KEY(namespace, business_key), UNIQUE(namespace, surrogate_key)
);
