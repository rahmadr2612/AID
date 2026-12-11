-- Aggregate only approved transactions; preserve separate currency totals.
SELECT d.date, b.region, f.currency, count(*) AS transaction_count,
       sum(f.amount) AS gross_amount
FROM fact_transactions f
JOIN dim_date d USING (date_sk)
JOIN dim_branches b USING (branch_sk)
WHERE f.transaction_status = 'SUCCESS'
GROUP BY ALL ORDER BY d.date, b.region, f.currency;
