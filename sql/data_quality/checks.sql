SELECT 'duplicate_business_key' AS check_name, count(*) AS failures
FROM (SELECT transaction_id_bk FROM fact_transactions GROUP BY 1 HAVING count(*) > 1)
UNION ALL
SELECT 'orphan_customer', count(*) FROM fact_transactions f LEFT JOIN dim_customers d USING(customer_sk) WHERE d.customer_sk IS NULL
UNION ALL
SELECT 'orphan_branch', count(*) FROM fact_transactions f LEFT JOIN dim_branches d USING(branch_sk) WHERE d.branch_sk IS NULL
UNION ALL
SELECT 'below_minimum_amount', count(*) FROM fact_transactions WHERE amount < 0.01;
