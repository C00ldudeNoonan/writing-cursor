# Python Performance Optimization Code Examples

This directory contains runnable code examples demonstrating the performance optimization principles discussed in the blog post.

## Files

### `profiling_timer.py`
Simple timing context manager for identifying bottlenecks in your pipelines. This is the first profiling tool you should use—it's simple, effective, and requires no external dependencies.

**Key takeaway:** Most performance problems are obvious if you just measure. Use this before diving into micro-profiling.

### `query_optimization_example.py`
Demonstrates why database query optimization often yields 10-100x improvements compared to Python code optimization. Shows the difference between filtering in Python vs. pushing filters to the storage layer.

**Key takeaway:** Fix the query before touching Python code. The bottleneck is usually I/O, not computation.

### `bigquery_query_profiling_example.sql`
Complete BigQuery SQL example with procedurally generated data. Shows how to use BigQuery's Execution Details to identify bottlenecks and optimize queries using clustering keys.

**Key takeaway:** Use your warehouse's query profiler to find bottlenecks. The example shows a 5-10x improvement (8-15 minutes to 45-90 seconds) by adding clustering, with zero Python code changes.

### `snowflake_query_profiling_example.sql`
Complete Snowflake SQL example with procedurally generated data (alternative version). Shows how to use Snowflake's query profiler to identify bottlenecks and optimize queries using clustering keys and partition pruning.

**Key takeaway:** Use your warehouse's query profiler to find bottlenecks. The example shows a 10x improvement (8 minutes to 45 seconds) by adding clustering, with zero Python code changes.

### `chunked_processing_example.py`
Shows how to process large files without running out of memory. Demonstrates the difference between loading entire files vs. processing in chunks.

**Key takeaway:** Memory problems are often architecture problems. Chunked processing can handle files larger than available RAM.

### `exponential_backoff_example.py`
Demonstrates exponential backoff with tenacity for resilient API calls and I/O operations. Shows naive retry logic vs. exponential backoff, and how to combine rate limiting with backoff.

**Key takeaway:** Exponential backoff prevents cascading failures and rate limit issues. Makes pipelines more resilient, which makes them faster in practice.

## Running the Examples

All examples are designed to be runnable with minimal setup:

```bash
# Run the timing example
python profiling_timer.py

# Run the query optimization example (demonstrates concepts)
python query_optimization_example.py

# Run the BigQuery query profiling example (requires BigQuery/GCP account)
# Copy and paste the SQL into BigQuery's SQL editor
# Replace 'YOUR_PROJECT' with your GCP project ID in the SETUP section
# The example generates its own data and creates its own dataset

# Run the Snowflake query profiling example (requires Snowflake account)
# Copy and paste the SQL into Snowflake's SQL editor
# The example generates its own data and creates its own database/schema
# Run the SETUP section first to create the database and schema

# Run the chunked processing example (demonstrates concepts)
python chunked_processing_example.py

# Run the exponential backoff example (demonstrates concepts)
python exponential_backoff_example.py
```

## Dependencies

These examples use standard library and common data engineering libraries:

- `tenacity` (for exponential_backoff_example.py)
- `requests` (for exponential_backoff_example.py)
- `pandas` (for chunked_processing_example.py)
- Standard library only (for profiling_timer.py)

**BigQuery example:** `bigquery_query_profiling_example.sql` requires a BigQuery/GCP account. The SQL generates its own data procedurally, so no external data files needed.

**Important:** Replace `YOUR_PROJECT` with your GCP project ID in the SETUP section. The script will create a `performance_demo` dataset. Then copy and paste the rest into BigQuery's SQL editor.

**Snowflake example:** `snowflake_query_profiling_example.sql` requires a Snowflake account. The SQL generates its own data procedurally, so no external data files needed. 

**Important:** Run the SETUP section first (lines 5-18) to create the database and schema. The script will create a `performance_demo` database and `query_profiling` schema, or you can uncomment Option 1 to use your existing database/schema. Then copy and paste the rest into Snowflake's SQL editor.

## Notes

- These are simplified examples for demonstration purposes
- In production, add error handling, logging, and proper resource management
- Always profile your actual code—these examples show the patterns, not your specific bottlenecks

