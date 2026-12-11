SELECT d.date, f.currency, f.transaction_status, count(*) AS transactions,
       sum(f.amount) AS amount_total
FROM fact_transactions f JOIN dim_date d USING(date_sk)
GROUP BY ALL ORDER BY d.date, f.currency, f.transaction_status;
