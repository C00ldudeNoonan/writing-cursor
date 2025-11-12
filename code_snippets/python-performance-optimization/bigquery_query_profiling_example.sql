-- BigQuery Query Profiling Example
-- This demonstrates the difference between poorly optimized and well-optimized queries
-- Using procedurally generated data

-- ============================================================================
-- SETUP: Create dataset (run this first)
-- ============================================================================

-- Option 1: Use existing dataset (recommended)
-- Replace 'YOUR_PROJECT' and 'YOUR_DATASET' with your actual project and dataset names
-- Or use the dataset selector in BigQuery UI

-- Option 2: Create new dataset for this example
-- Note: In BigQuery, datasets are typically created via the UI or bq command line
-- For this example, either:
--   1. Use an existing dataset (replace 'performance_demo' with your dataset name)
--   2. Create dataset via UI: BigQuery Console → Create Dataset → name it "performance_demo"
--   3. Or use: bq mk --dataset YOUR_PROJECT:performance_demo

-- Note: In BigQuery, you select the dataset in the UI or use fully qualified names
-- Format: project.dataset.table
-- Example: `my-project.performance_demo.sales_fact`

-- ============================================================================
-- STEP 1: Create sample data with procedurally generated tables
-- ============================================================================

-- Create a fact table with procedurally generated data
-- This simulates a large sales/fact table (10 million rows)
-- Large enough to show significant performance differences with optimization
-- Using CROSS JOIN of smaller arrays to avoid BigQuery's GENERATE_ARRAY size limit
--
-- IMPORTANT: Replace 'performance_demo' with your dataset name, or use fully qualified name:
-- Option A (if dataset is selected in UI): sales_fact
-- Option B (fully qualified): `YOUR_PROJECT.performance_demo.sales_fact`
CREATE OR REPLACE TABLE performance_demo.sales_fact
AS
SELECT
    -- Generate date range for last 5 years (more realistic distribution)
    DATE_ADD(
        DATE '2019-01-01',
        INTERVAL CAST(RAND() * 1825 AS INT64) DAY
    ) AS sale_date,
    
    -- Generate random product IDs (1-1000)
    CAST(RAND() * 999 + 1 AS INT64) AS product_id,
    
    -- Generate random customer IDs (1-50000)
    CAST(RAND() * 49999 + 1 AS INT64) AS customer_id,
    
    -- Generate random sale amounts (skewed distribution - more small sales)
    CASE 
        WHEN RAND() < 0.7 THEN CAST(RAND() * 90 + 10 AS NUMERIC)
        WHEN RAND() < 0.9 THEN CAST(RAND() * 400 + 100 AS NUMERIC)
        ELSE CAST(RAND() * 4500 + 500 AS NUMERIC)
    END AS sale_amount,
    
    -- Generate random region codes (1-50)
    CAST(RAND() * 49 + 1 AS INT64) AS region_id,
    
    -- Sequential transaction ID (using row number from cross join)
    ((n1 - 1) * 10000 + (n2 - 1) * 10 + (n3 - 1) + 1) AS transaction_id
FROM UNNEST(GENERATE_ARRAY(1, 1000)) AS n1
CROSS JOIN UNNEST(GENERATE_ARRAY(1, 1000)) AS n2
CROSS JOIN UNNEST(GENERATE_ARRAY(1, 10)) AS n3;  -- 1000 x 1000 x 10 = 10 million rows

-- Create a dimension table for products
-- This is a small dimension table (typical star schema pattern)
CREATE OR REPLACE TABLE performance_demo.product_dim
AS
SELECT
    product_id,
    CONCAT('Product ', LPAD(CAST(product_id AS STRING), 4, '0')) AS product_name,
    CAST(RAND() * 9 + 1 AS INT64) AS category_id,
    CASE 
        WHEN MOD(product_id, 3) = 0 THEN 'High Value'
        WHEN MOD(product_id, 3) = 1 THEN 'Medium Value'
        ELSE 'Low Value'
    END AS product_tier,
    -- Add some additional realistic attributes
    CASE 
        WHEN MOD(product_id, 5) = 0 THEN 'Electronics'
        WHEN MOD(product_id, 5) = 1 THEN 'Clothing'
        WHEN MOD(product_id, 5) = 2 THEN 'Home & Garden'
        WHEN MOD(product_id, 5) = 3 THEN 'Sports'
        ELSE 'Other'
    END AS department
FROM UNNEST(GENERATE_ARRAY(1, 1000)) AS product_id;

-- ============================================================================
-- STEP 2: BAD QUERY - Full table scan, no clustering, inefficient joins
-- ============================================================================

-- This query demonstrates common anti-patterns:
-- 1. Full table scan on large fact table
-- 2. Filtering in the WHERE clause without clustering
-- 3. No clustering key optimization
-- 4. Cartesian join risk (though we'll avoid actual cartesian)

-- BAD: Query that scans entire table, then filters
-- This will scan all 10 million rows before filtering
-- Since we created the table WITHOUT clustering in STEP 1, BigQuery must scan all rows
SELECT 
    pd.product_name,
    pd.product_tier,
    COUNT(*) AS transaction_count,
    SUM(sf.sale_amount) AS total_revenue,
    AVG(sf.sale_amount) AS avg_sale_amount
FROM performance_demo.sales_fact sf
JOIN performance_demo.product_dim pd ON sf.product_id = pd.product_id
WHERE sf.sale_date >= '2020-01-01'  -- Filter after scanning all 10M rows
  AND sf.region_id = 5               -- Another filter after scan
GROUP BY pd.product_name, pd.product_tier
ORDER BY total_revenue DESC
LIMIT 10;


-- ============================================================================
-- STEP 3: OPTIMIZE THE TABLE - Add clustering for better performance
-- ============================================================================

-- BigQuery: Add clustering to an existing table
-- Approach: Create a clustered copy, then drop the old table and rename
-- (Alternative: You could also use ALTER TABLE ... SET OPTIONS (clustering_fields = ['sale_date']),
--  but this approach ensures the data is immediately reorganized with clustering)
CREATE OR REPLACE TABLE performance_demo.sales_fact_clustered
CLUSTER BY sale_date
AS
SELECT * FROM performance_demo.sales_fact;

-- Drop the old table and rename the clustered table
DROP TABLE performance_demo.sales_fact;
ALTER TABLE performance_demo.sales_fact_clustered RENAME TO sales_fact;

-- Note: This operation will reorganize the table data, which may take a few minutes
-- BigQuery will automatically cluster the data by sale_date
-- Clustering helps BigQuery skip irrelevant data blocks during queries

-- ============================================================================
-- STEP 4: GOOD QUERY - Leverages clustering and better filtering
-- ============================================================================

-- GOOD: Query with clustering key
-- The clustering on sale_date allows BigQuery to skip irrelevant clusters
SELECT 
    pd.product_name,
    pd.product_tier,
    COUNT(*) AS transaction_count,
    SUM(sf.sale_amount) AS total_revenue,
    AVG(sf.sale_amount) AS avg_sale_amount
FROM performance_demo.sales_fact sf
JOIN performance_demo.product_dim pd ON sf.product_id = pd.product_id
WHERE sf.sale_date >= '2020-01-01'  -- Clustering helps skip irrelevant clusters
  AND sf.region_id = 5
GROUP BY pd.product_name, pd.product_tier
ORDER BY total_revenue DESC
LIMIT 10;


-- ============================================================================
-- STEP 5: USE BIGQUERY'S EXECUTION DETAILS UI
-- ============================================================================

-- After running queries in BigQuery, you can view the Execution Details:
-- 1. Run your query in BigQuery UI
-- 2. Click on the "Execution Details" tab (below the results)
-- 3. You'll see:
--    - Bytes processed
--    - Bytes shuffled
--    - Slot time (compute time)
--    - Query stages and execution graph
--    - Rows read vs rows returned
--    - Time breakdown by stage
-- 4. Compare "Bytes processed" between bad and good queries
--    - Bad query: ~400-600 MB (scans all 10M rows)
--    - Good query: ~80-120 MB (only scans 2024 data, ~2M rows)

-- ============================================================================
-- STEP 6: ADDITIONAL OPTIMIZATION - Create materialized view for common queries
-- ============================================================================

-- For frequently run queries, consider a materialized view
CREATE MATERIALIZED VIEW IF NOT EXISTS performance_demo.sales_summary_by_product
AS
SELECT 
    sf.sale_date,
    pd.product_name,
    pd.product_tier,
    sf.region_id,
    COUNT(*) AS transaction_count,
    SUM(sf.sale_amount) AS total_revenue,
    AVG(sf.sale_amount) AS avg_sale_amount
FROM performance_demo.sales_fact sf
JOIN performance_demo.product_dim pd ON sf.product_id = pd.product_id
GROUP BY sf.sale_date, pd.product_name, pd.product_tier, sf.region_id;

-- Now query the materialized view (much faster for repeated queries)
SELECT 
    product_name,
    product_tier,
    SUM(transaction_count) AS total_transactions,
    SUM(total_revenue) AS total_revenue,
    AVG(avg_sale_amount) AS avg_sale_amount
FROM performance_demo.sales_summary_by_product
WHERE sale_date >= '2024-01-01'
  AND region_id = 5
GROUP BY product_name, product_tier
ORDER BY total_revenue DESC
LIMIT 10;

-- ============================================================================
-- STEP 7: COMPARE PERFORMANCE METRICS
-- ============================================================================

-- Query to check table statistics and clustering
SELECT 
    table_name,
    row_count,
    size_bytes,
    clustering_ordinal_position,
    clustering_column
FROM performance_demo.INFORMATION_SCHEMA.TABLE_OPTIONS
WHERE table_name IN ('sales_fact', 'product_dim')
  AND option_name = 'clustering';

-- Check table details including clustering info
SELECT 
    table_name,
    row_count,
    size_bytes,
    clustering_ordinal_position,
    clustering_column
FROM performance_demo.INFORMATION_SCHEMA.COLUMNS
WHERE table_name = 'sales_fact'
ORDER BY clustering_ordinal_position;

-- Check query history to compare execution times and bytes processed
-- Note: BigQuery query history is available in the UI or via INFORMATION_SCHEMA.JOBS
SELECT
    job_id,
    creation_time,
    query,
    total_bytes_processed,
    total_slot_ms,
    total_bytes_billed
FROM `region-us.INFORMATION_SCHEMA.JOBS_BY_PROJECT`
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
  AND query LIKE '%sales_fact%'
ORDER BY creation_time DESC
LIMIT 10;

-- ============================================================================
-- KEY TAKEAWAYS:
-- ============================================================================
-- 
-- 1. BAD QUERY: Full table scan, no clustering
--    - Scans all 10M rows
--    - Filters after scanning
--    - High compute cost (high bytes processed, high slot time)
--    - Slow execution (2-5 minutes estimated, depending on slot allocation)
--    - Execution Details shows: All bytes processed, high shuffle bytes
--
-- 2. GOOD QUERY: With clustering
--    - Only scans relevant clusters (date range)
--    - Filters during scan using clustering key
--    - Much lower compute cost (fewer bytes processed, less slot time)
--    - Fast execution (15-30 seconds estimated)
--    - Execution Details shows: Fewer bytes processed, clustering used
--    - With 10M rows over 5 years, 2024 data subset is ~2M rows
--    - Clustering helps BigQuery skip irrelevant date clusters entirely
--
-- 3. USE EXECUTION DETAILS: Check actual performance in BigQuery UI
--    - View bytes processed (this is what you pay for)
--    - See slot time (compute time)
--    - Monitor bytes shuffled between stages
--    - Identify bottlenecks in query stages
--
-- 4. MATERIALIZED VIEWS: For frequently run queries
--    - Pre-compute aggregations
--    - Trade storage for query speed
--    - Auto-refresh options available
--    - BigQuery automatically uses the materialized view when possible
--
-- 5. BIGQUERY COST OPTIMIZATION:
--    - Bytes processed is what you pay for (not rows)
--    - Clustering reduces bytes processed by skipping irrelevant data
--    - Partitioning (by date) is even better than clustering for date filters
--    - Use clustering on high-cardinality columns used in WHERE clauses
--
-- ============================================================================

