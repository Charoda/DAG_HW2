\pset pager off
SELECT 'stg.batch' AS relation, COUNT(*) AS rows FROM stg.batch
UNION ALL SELECT 'stg.purchase_raw', COUNT(*) FROM stg.purchase_raw
UNION ALL SELECT 'stg.reject', COUNT(*) FROM stg.reject
UNION ALL SELECT 'ods.store', COUNT(*) FROM ods.store
UNION ALL SELECT 'ods.product', COUNT(*) FROM ods.product
UNION ALL SELECT 'ods.purchase', COUNT(*) FROM ods.purchase
ORDER BY 1;

SELECT batch_id, source_key, row_count, rejected_count
FROM stg.batch
ORDER BY batch_id;

SELECT COUNT(*) AS purchases,
       COUNT(DISTINCT (product_id, purchased_at)) AS unique_keys
FROM ods.purchase;

SELECT product_id, purchased_at, COUNT(*) AS copies
FROM ods.purchase
GROUP BY product_id, purchased_at
HAVING COUNT(*) > 1;
