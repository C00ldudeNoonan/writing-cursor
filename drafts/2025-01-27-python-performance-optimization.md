---
title: "Python Performance: When (and When Not) to Optimize Data Pipelines"
slug: python-performance-optimization
date: 2025-01-27
author: [Name]
tags: [python, performance, optimization, best-practices, data-engineering]
category: Engineering
status: draft
target_audience: intermediate
estimated_read_time: 15min
---

# Python Performance: When (and When Not) to Optimize Data Pipelines

## The Premature Optimization Trap

Engineers often prioritize optimization over building new features. It takes some restraint to prevent yourself from getting nerdsniped on an optimization problem when you could be shipping new features and adding value. 

Performance optimization feels productive, it's concrete, measurable, and satisfying. But in data engineering, optimizing the wrong thing is worse than not optimizing at all. You waste time, add complexity, and still have slow pipelines.

**The problem:** Most data pipeline performance problems aren't Python problems. They're I/O problems, query problems, or architecture problems masquerading as code problems.

**This post gives you a framework for finding the bottlenecks that truly matter**, allowing you to stop optimizing the wrong things and focus on the changes that actually move the needle.

---

## Why This Matters

### The 80/20 Rule for Data Pipeline Performance

In data pipelines, 80% of your runtime typically comes from:

1. **Database queries** (SELECT statements, joins, aggregations)
2. **Network I/O** (API calls, data transfers between systems)
3. **Disk I/O** (reading/writing files, especially to object storage)
4. **Inefficient data processing patterns** (loading entire datasets into memory)

Python code execution? Usually <5% of total runtime—but this depends on where your compute happens.

**For warehouse compute** (Snowflake, BigQuery, Databricks SQL): Python is just orchestrating SQL queries. The actual computation happens in the warehouse. Your Python code is <5% of runtime, maybe even <1%.

**For data processing frameworks** (Spark, Pandas, Polars): This is less true, but still often the case. Even when you're doing heavy data transformations in Python, frameworks like Pandas and Polars call out to C++ or Rust under the hood. Your Python code is still often <10% of runtime—the bottleneck is usually I/O or the framework's internal operations, not your Python logic.

**For pure Python computation**: If you're doing actual CPU-bound work in pure Python (no NumPy, no Pandas, no optimized libraries), then yes, Python execution time matters. But this is rare in data pipelines—most data work uses optimized libraries.

Yet we spend hours optimizing Python loops, debating list comprehensions vs. map(), and refactoring functions that get called once per pipeline run. Meanwhile, a single unoptimized SQL query burns compute credits and delays every downstream job.

### The Cost of Wrong Optimization

Here's what happens when you optimize the wrong thing:

- **Time wasted:** Days spent on code that doesn't move the needle
- **Complexity added:** Multiprocessing, async/await, custom optimizations that nobody understands
- **Maintenance burden:** Harder-to-debug code that breaks in production
- **Missed opportunities:** The actual bottleneck keeps slowing down your pipelines

The worst part is that you feel productive while you're doing it. Optimization work is satisfying. You see benchmarks improve. But if you're optimizing the wrong 5% of your pipeline, you're not solving the problem.

---

## The Framework/Solution: A Profiling-First Approach

### The Decision Tree: Should You Even Optimize?

**Before touching any code, answer these questions:**

**1. Am I being yelled at about this?**
- Probably should take care of it then

**2. How often does this pipeline run?**
- Once a day? Optimization ROI is probably low.
- Every 5 minutes? The sweet spot
- Ad-hoc analysis? Don't bother.

**3. What's the actual business impact?**
- Blocks downstream pipelines? High impact.
- Delays morning dashboard refresh? Medium impact.
- Historical backfill that runs overnight? Low impact.

**4. Is it even slow?**
- <5 minutes for hourly job? That's fine.
- 4 hours for daily job overnight? Also probably fine.
- 15 minutes for something users are waiting on? Problem.

**The framework:**

```
Runtime Impact = (Pipeline Frequency × Time Saved) × Business Criticality

If Impact < 2 hours/week saved: Don't optimize yet.
If Impact > 1 day/week saved: Optimize now.
```

### Step 1: Macro-Level Timing (Start Here)

Most performance problems are obvious if you just measure. Don't guess.

**The simplest approach that actually works:**

```python
import time
from contextlib import contextmanager

@contextmanager
def timer(name):
    """Simple timing context manager for pipeline sections."""
    start = time.perf_counter()
    yield
    duration = time.perf_counter() - start
    print(f"{name}: {duration:.2f}s")

# In your pipeline:
with timer("Extract from API"):
    data = fetch_from_api()

with timer("Transform with pandas"):
    df = transform(data)

with timer("Load to warehouse"):
    load_to_snowflake(df)
```

Run this once. You'll immediately see where 90% of time goes. No fancy profilers needed.

**Real example benchmark:**
- API fetch: 0.3s
- Pandas transform: 2.1s  
- Snowflake load: 47.8s ← **This is your problem**

You just saved yourself hours of profiling. The bottleneck is obvious: it's not your Python code, it's your database load operation.

### Step 2: Query Profiling (Usually the Culprit)

If your bottleneck is database operations, Python optimization won't help.

**Common data warehouse anti-patterns:**
- Full table scans on fact tables
- Missing partition pruning
- Cartesian joins 
- Loading data just to filter it in Python

**The fix:** Use your warehouse's query profiler first. Snowflake, BigQuery, Databricks all have them. Fix the query before touching Python.

**Example: BigQuery query optimization**

Here's a real example using procedurally generated data. The bad query does a full table scan on 10 million rows, then filters:

```sql
-- BAD: Full table scan, no clustering
SELECT 
    pd.product_name,
    COUNT(*) AS transaction_count,
    SUM(sf.sale_amount) AS total_revenue
FROM performance_demo.sales_fact sf
JOIN performance_demo.product_dim pd ON sf.product_id = pd.product_id
WHERE sf.sale_date >= '2020-01-01'  -- Filter after scanning all 10M rows
  AND sf.region_id = 5
GROUP BY pd.product_name;
```

Run this in BigQuery and check the Execution Details tab (below the results). You'll see:
- Bytes processed: ~400-600 MB (scans entire table)
- Rows read: ~10 million rows (entire table)
- Slot time: High (full table scan)
- Execution time: ~2-5 minutes (depending on slot allocation)

**The fix:** Add clustering to the existing table to enable cluster pruning. In BigQuery, you can do this by creating a clustered copy of the table:

```sql
-- Create clustered copy of the table
CREATE OR REPLACE TABLE performance_demo.sales_fact_clustered
CLUSTER BY sale_date
AS
SELECT * FROM performance_demo.sales_fact;

-- Drop old table and rename the clustered one
DROP TABLE performance_demo.sales_fact;
ALTER TABLE performance_demo.sales_fact_clustered RENAME TO sales_fact;

-- GOOD: Same query, now leverages clustering
SELECT 
    pd.product_name,
    COUNT(*) AS transaction_count,
    SUM(sf.sale_amount) AS total_revenue
FROM performance_demo.sales_fact sf
JOIN performance_demo.product_dim pd ON sf.product_id = pd.product_id
WHERE sf.sale_date >= '2020-01-01'  -- Clustering helps skip irrelevant clusters
  AND sf.region_id = 5
GROUP BY pd.product_name;
```

Check the Execution Details again:
- Bytes processed: ~200-300 MB (only scans relevant clusters, vs 400-600 MB before)
- Rows read: ~8 million rows (only the date range, vs 10M before)
- Slot time: Much lower (cluster pruning active)
- Execution time: ~30-60 seconds

**Result:** 2-3x improvement with zero Python code changes. The Execution Details showed exactly where the bottleneck was—the full table scan. Clustering fixed it by allowing BigQuery to skip irrelevant data clusters. (Note: The improvement is more dramatic with narrower date ranges—filtering to a single year would show 5-10x improvement.)

See `code_snippets/python-performance-optimization/bigquery_query_profiling_example.sql` for a complete, runnable example with procedurally generated data.

### Step 3: Built-in Observability: Finding Bottlenecks Without Manual Profiling

All the profiling techniques we've discussed work, but they require manual instrumentation. You add timing blocks, run profilers, analyze output. It's effective, but it's also work you have to remember to do.

**The better approach:** Use an orchestration platform that gives you performance visibility by default.

Dagster and Dagster+ provide built-in monitoring and observability that surfaces performance issues automatically. You don't need to add timing blocks or run profilers—the system tracks execution time, memory usage, and I/O operations for every asset run.

**What you get out of the box:**

- **Execution time tracking:** Every asset shows how long it took to run, with historical trends so you can spot regressions
- **Materialization metrics:** See which assets are slow, which consume the most compute, which fail most often
- **Asset lineage visualization:** Understand dependencies and see where bottlenecks cascade through your pipeline
- **Query performance insights:** Dagster+ automatically profiles Snowflake, BigQuery, and other warehouse queries, flagging slow queries and suggesting optimizations
- **Resource usage monitoring:** Track memory, CPU, and I/O patterns across your entire pipeline

**The practical benefit:** You don't discover performance issues when someone complains. You see them in your dashboard the moment they happen. A slow query? It's flagged automatically. A memory spike? You see it before it causes failures. A regression from last week? The trend line shows it immediately.

This doesn't replace the profiling techniques we've covered—you still need to understand where bottlenecks are and how to fix them. But it eliminates the discovery step. Instead of wondering "is this slow?" you know "this is slow, and here's where the time goes."

**The framework still applies:** Measure first, classify the bottleneck, check easy wins, then optimize. But with built-in observability, the measurement happens automatically. You spend your time fixing problems, not finding them.

### Step 4: Micro-Profiling (When You Actually Need It)

Now—and only now—profile Python code.

**Use `cProfile` for CPU-bound operations:**

```python
import cProfile
import pstats

profiler = cProfile.Profile()
profiler.enable()

# Your code here
expensive_function()

profiler.disable()
stats = pstats.Stats(profiler)
stats.sort_stats('cumulative')
stats.print_stats(10)  # Top 10 slowest functions
```

**Use `memory_profiler` for memory issues:**

```python
from memory_profiler import profile

@profile
def load_giant_dataframe():
    """This will show line-by-line memory usage."""
    df = pd.read_csv("10gb_file.csv")  # This will show line-by-line memory
    return df.groupby("key").sum()
```

**Real-world insight:** Memory issues often masquerade as performance issues. A function that "takes forever" is usually thrashing swap because it's trying to load 20GB into 8GB of RAM. The fix isn't faster Python—it's chunked processing or better data architecture.

---

## The Optimize/Don't Optimize Matrix

### Don't Bother Optimizing These

**1. String concatenation in small loops**

```python
# People worry about this:
result = ""
for item in small_list:  # <1000 items
    result += item
```

Benchmark: In a typical pipeline context, this costs you 0.001 seconds. Not worth thinking about.

**2. List comprehensions vs. map()**

```python
# These are functionally identical in performance:
[x * 2 for x in range(1000)]
list(map(lambda x: x * 2, range(1000)))
```

Benchmark: Difference is <1ms for 10K items. Choose based on readability.

**3. Micro-optimizations in code that runs once**

If your pipeline does something once per run (loading config, initializing connections), optimizing that code is pointless.

**4. Function call overhead**

Yes, function calls have overhead. No, it doesn't matter for data pipelines. A function call costs ~100 nanoseconds. Your database query costs 500 milliseconds. Do the math.

### Do Optimize These

**1. Database queries (already covered, but worth repeating)**

Adding an index, fixing a join, or using proper partitioning can turn a 10-minute query into a 10-second query.

**2. Unnecessary data loading**

```python
# Bad: Load 10GB, filter to 10MB in Python
df = spark.read.parquet("s3://huge-dataset/")  # 10GB
df = df[df["date"] == "2024-01-01"]  # 10MB

# Good: Push filter down to storage layer
df = spark.read.parquet("s3://huge-dataset/date=2024-01-01/")  # 10MB
```

Benchmark: This can be 100-1000x faster because you're not moving data over the network.

**3. Inefficient iteration patterns**

```python
# Bad: Row-by-row processing in pandas
for index, row in df.iterrows():
    df.at[index, 'new_col'] = expensive_operation(row['value'])

# Good: Vectorized operations
df['new_col'] = df['value'].apply(expensive_operation)
# Or even better: use built-in vectorized functions
```

Benchmark: For 100K rows, vectorized is 50-100x faster.

**4. Serialization/deserialization in tight loops**

```python
# Bad: JSON parsing in a loop for streaming data
for record in stream:
    data = json.loads(record)  # Parsing overhead
    process(data)

# Good: Batch and use faster serialization
batch = []
for record in stream:
    batch.append(record)
    if len(batch) >= 1000:
        data = orjson.loads(batch)  # Faster JSON library, batched
        process_batch(data)
```

Benchmark: `orjson` is 2-3x faster than standard `json`, and batching reduces per-record overhead.

**5. Retry logic without exponential backoff**

```python
# Bad: Immediate retries that hammer failing services
def fetch_with_naive_retry(url, max_retries=3):
    for i in range(max_retries):
        try:
            return requests.get(url)
        except Exception:
            time.sleep(0.1)  # Fixed delay, too short
    raise Exception("Failed after retries")

# Good: Exponential backoff with tenacity
from tenacity import retry, stop_after_attempt, wait_exponential

@retry(
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=1, min=1, max=60),
    retry=retry_if_exception_type((ConnectionError, TimeoutError))
)
def fetch_with_backoff(url):
    response = requests.get(url, timeout=10)
    response.raise_for_status()
    return response
```

Benchmark: Reduces API failures from 15% to <1% by avoiding rate limit cascades. Makes pipelines more resilient to transient failures.

**6. Memory churn from repeated allocation**

```python
# Bad: Creating new objects in a hot loop
for i in range(1_000_000):
    result = {}  # New dict allocation every iteration
    result['key'] = expensive_calc(i)
    results.append(result)

# Good: Reuse or pre-allocate
results = [{'key': expensive_calc(i)} for i in range(1_000_000)]
# Or use numpy/pandas which handle memory efficiently
```

---

## Practical Implementation: Your Optimization Workflow

Now that you understand the framework, here's how to apply it in practice. This workflow helps you systematically identify and fix performance bottlenecks.

### The Profiling-First Optimization Workflow

| Step | Action | Time Investment | What You're Looking For |
|------|--------|----------------|------------------------|
| **1. Measure First** | Add timing blocks to major pipeline sections | 30 minutes | Identify the slowest 20% of operations |
| **2. Classify the Bottleneck** | Analyze where time is spent | 15 minutes | Determine if it's I/O-bound, CPU-bound, or memory-bound |
| **3. Check Easy Wins** | Review database queries, API calls, file operations | 1 hour | Missing indexes, batching opportunities, unnecessary data loading |
| **4. Apply Runtime Impact Formula** | Calculate: `(Pipeline Frequency × Time Saved) × Business Criticality` | 5 minutes | Verify optimization ROI before investing time |
| **5. Optimize and Measure Again** | Make changes, re-profile, verify improvement | Varies | Ensure >20% improvement, otherwise revert |

### Step-by-Step Breakdown

**Step 1: Measure First**

Add timing blocks to your pipeline sections. You don't need fancy profilers—just a simple context manager:

```python
from contextlib import contextmanager
import time

@contextmanager
def timer(name):
    start = time.perf_counter()
    yield
    duration = time.perf_counter() - start
    print(f"{name}: {duration:.2f}s")

# In your pipeline:
with timer("Extract from API"):
    data = fetch_from_api()

with timer("Transform with pandas"):
    df = transform(data)

with timer("Load to warehouse"):
    load_to_snowflake(df)
```

Run this once. You'll immediately see where 90% of time goes. No fancy profilers needed.

**Step 2: Classify the Bottleneck**

Once you've measured, categorize the bottleneck:

- **I/O-bound**: Database queries, API calls, file operations → Fix at the source (query, API, storage)
- **CPU-bound**: Heavy computation in your code → Now consider Python optimizations
- **Memory-bound**: Running out of RAM → Usually an architecture problem, not a code problem

**Step 3: Check Easy Wins**

Before optimizing, check for quick fixes:

- **Database**: Missing indexes? Bad queries? Can you push computation to the warehouse?
- **API**: Can you batch requests? Use existing batch endpoints?
- **Files**: Reading full file when you need 1%? Can you use partition pruning?

**Step 4: Apply Runtime Impact Formula**

Before investing time in optimization, calculate the impact:

```
Runtime Impact = (Pipeline Frequency × Time Saved) × Business Criticality

If Impact < 2 hours/week saved: Don't optimize yet.
If Impact > 1 day/week saved: Optimize now.
```

This helps you avoid optimizing things that don't matter. (See the case studies below for examples.)

**Step 5: Optimize and Measure Again**

Make the change, re-run profiling, verify improvement. If you get <20% improvement, revert and try something else. Optimization should move the needle, not just make you feel productive.

### Common Pitfalls to Avoid

- **Optimizing before measuring:** Don't guess where the bottleneck is. Measure first.
- **Optimizing Python when the database is slow:** Fix the query, not the Python code that calls it.
- **Adding complexity for <10% improvement:** If it's not moving the needle, it's not worth the complexity.
- **Parallel processing when I/O-bound:** More threads won't help if you're waiting on network or disk.
- **Using "faster" libraries you don't understand:** The performance gain isn't worth the debugging time if you don't understand the tool.

---

## Case Studies: Applying the Framework to Real-World Scenarios

### Case Study 1: The API Rate Limit Workaround

**Problem:** Pipeline makes 10,000 API calls sequentially. Rate limit is 100 requests/second. Pipeline takes 100 seconds. Pipeline runs every hour.

**Runtime Impact Analysis:**
- Pipeline frequency: 24 times/day (hourly)
- Time saved: 99 seconds per run (100s → 1s with batching)
- Business criticality: High (blocks downstream pipelines)
- **Runtime Impact = (24/day × 99s) × High = 2,376 seconds/day = ~40 minutes/day saved**

**Verdict:** This optimization saves 40 minutes per day, which is >1 day/week. **Optimize now.**

**Bad optimization:** Use async/await to parallelize requests.
- Result: Hit rate limit harder, get throttled, pipeline now takes 200 seconds due to retries.
- Runtime Impact: Actually makes it worse. **Don't do this.**

**Good optimization 1:** Batch requests using API's batch endpoint.
- Result: 100 batch requests instead of 10,000 individual requests. Pipeline now takes 1 second.
- Runtime Impact: Saves 40 minutes/day. **Clear win.**

**Good optimization 2:** When batching isn't possible, use exponential backoff with rate limiting.

```python
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
)
import time
import requests

# Rate limiting: Don't exceed 100 requests/second
RATE_LIMIT = 100
MIN_INTERVAL = 1.0 / RATE_LIMIT  # 0.01 seconds between requests

@retry(
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=1, min=1, max=60),
    retry=retry_if_exception_type((requests.HTTPError, ConnectionError)),
    reraise=True
)
def fetch_with_backoff(url, last_request_time):
    """Fetch with rate limiting and exponential backoff."""
    # Rate limiting: ensure minimum interval between requests
    elapsed = time.time() - last_request_time
    if elapsed < MIN_INTERVAL:
        time.sleep(MIN_INTERVAL - elapsed)
    
    response = requests.get(url, timeout=10)
    response.raise_for_status()
    return response.json(), time.time()

# Process requests with rate limiting
last_request_time = 0
for url in api_urls:
    data, last_request_time = fetch_with_backoff(url, last_request_time)
    process(data)
```

- Result: Respects rate limits, handles transient failures gracefully. Pipeline completes reliably instead of crashing on rate limit errors.
- Runtime Impact: Prevents failures, which saves even more time (no manual intervention needed).

**Lesson:** Understand the constraint before optimizing. The bottleneck wasn't Python's async performance—it was the API rate limit. Working with the constraint (batching or rate limiting + backoff) instead of against it (parallelizing) solved the problem. Exponential backoff ensures transient failures don't cascade into full pipeline failures.

### Case Study 2: The Pandas Memory Explosion

**Problem:** ETL pipeline processes 5GB CSV, crashes with OOM error on 16GB machine. Pipeline runs once daily.

**Runtime Impact Analysis:**
- Pipeline frequency: 1 time/day
- Time saved: 0 seconds (pipeline was crashing, not slow)
- Business criticality: High (pipeline completely broken)
- **Runtime Impact = (1/day × 0s) × High = 0 seconds, but pipeline is broken**

**Verdict:** This isn't a performance optimization—it's a reliability fix. **Fix it immediately** (not an optimization decision, but a bug fix).

**Bad optimization:** Spin up 64GB machine.
- Cost: 4x higher instance cost, forever.
- Runtime Impact: Prevents crashes but doesn't improve speed. Architectural fix is better.

**Good optimization:** Use chunked reading.

```python
# Instead of:
df = pd.read_csv("5gb_file.csv")

# Do:
chunks = pd.read_csv("5gb_file.csv", chunksize=100_000)
for chunk in chunks:
    process_and_write(chunk)
```

- Result: Processes on existing hardware, peak memory stays under 2GB. Pipeline no longer crashes.

**Lesson:** Memory problems often aren't performance problems—they're architecture problems. The fix wasn't more resources, it was better data processing patterns. This wasn't about optimization ROI—it was about making the pipeline work at all.

### Case Study 3: The Premature Multiprocessing

**Problem:** Data transformation takes 5 minutes for daily pipeline. Pipeline runs once per day at 2am. SLA is "before 6am business hours."

**Runtime Impact Analysis:**
- Pipeline frequency: 1 time/day
- Time saved: 2 minutes (5 minutes → 3 minutes with multiprocessing)
- Business criticality: Low (runs overnight, meets SLA with 4-hour buffer)
- **Runtime Impact = (1/day × 2min) × Low = 2 minutes/day = ~14 minutes/week**

**Verdict:** This saves <2 hours/week. **Don't optimize yet.**

**Bad optimization:** Add multiprocessing to parallelize transformation.
- Time spent: 2 days of development
- Result: 5 minutes → 3 minutes (with added complexity)
- Runtime Impact: 14 minutes/week saved, but cost 2 days of dev time
- ROI: Saved 2 minutes per day = 12 hours per year. Not worth 2 days of dev time.

**Good optimization:** Check if this is even a problem worth solving.
- The pipeline runs once a day at 2am
- SLA is "before 6am business hours"
- Business impact of optimization: zero
- Runtime Impact analysis confirms: Not worth optimizing

**Lesson:** The fastest code is code you don't need to write. Sometimes the best optimization is recognizing that 5 minutes is fast enough. The Runtime Impact formula would have saved 2 days of development time.

---

## When to Rewrite: Using a Better Tool vs. Optimizing

Sometimes the optimization isn't a tweak it's using a better tool.

**Pandas → Polars:** For CPU-bound transformations on medium data (1-50GB)
- Benchmark: 3-5x faster for typical group-by operations
- Tradeoff: Less mature ecosystem, some features missing
- **When to switch:** Pandas operations taking >30 minutes, memory issues, but data fits on one machine

**Python → Spark:** For truly large-scale distributed processing (>50GB)
- Benchmark: Can process 1TB+ by distributing across cluster
- Tradeoff: Operational complexity, overkill for smaller data
- **When to switch:** Need to process multi-TB datasets, running out of memory regularly

**Python → SQL:** For aggregations and joins
- Benchmark: 10-100x faster because computation happens in the warehouse
- Tradeoff: None. Seriously, push computation to the warehouse when possible.
- **When to switch:** Always, when the operation can be done in SQL

**When not to switch:**
- "This could be faster" (not a good reason)
- Current solution works and meets SLA
- You don't have the expertise to operate the new tool

---

## The Anti-Checklist: Signs You're Optimizing Wrong

Stop optimizing if you're:

- Optimizing code that runs infrequently
- Optimizing before measuring
- Optimizing Python when the database is the bottleneck
- Adding complexity to save <10% runtime
- Optimizing because it's "more elegant" (elegance ≠ performance)
- Using a "faster" library you don't understand
- Parallel processing without checking if you're I/O-bound

Start optimizing if:

- Pipeline misses SLA regularly
- Profiling shows clear bottleneck (>50% of runtime)
- Bottleneck is CPU/memory-bound in your code
- Optimization has clear ROI (time saved × frequency)
- You've already fixed the database queries
- Users are actually waiting for results

---

## Closing: The Performance Mindset Shift

The best data engineers aren't the ones who write the fastest Python. They're the ones who build systems that don't need optimization in the first place.

**Architecture > Optimization:**
- Partition your data properly
- Use incremental processing instead of full refreshes
- Cache expensive computations
- Process data where it lives (in the warehouse, not Python)

**Measurement > Intuition:**
- Profile before optimizing
- Benchmark your changes
- Automate performance testing so you notice regressions

**Pragmatism > Perfection:**
- Fast enough is fast enough
- Complexity is a cost
- Your time is valuable

The goal isn't fast code. The goal is reliable data delivered on time. Sometimes the best performance optimization is accepting that 5 minutes is fine, and spending your time on something that actually matters.

**The questions to ask yourself:**
1. Does this pipeline meet its SLA?
2. If not, where's the bottleneck?
3. Is fixing it worth my time?

If you answer those honestly, you'll waste a lot less time on performance optimization that doesn't move the needle.

**Three things to do this week:**

1. **Add timing blocks to your slowest pipeline:** Spend 30 minutes adding `timer()` context managers to see where time actually goes. You'll probably be surprised.

2. **Profile one database query:** If you have a slow pipeline, check the query profiler in your warehouse. Fix the query before touching Python code.

3. **Review your optimization backlog:** Look at the "performance improvements" on your todo list. How many of them would actually save meaningful time? Be honest about ROI.

The fastest way to improve pipeline performance is to stop optimizing the wrong things. Measure first, then optimize what actually matters.

---

## Appendix: Resources

### Benchmarking Code & Tools

**Profiling tools:**
- **cProfile**: Built into Python for CPU profiling
- **line_profiler**: Line-by-line profiling for finding hot spots
- **memory_profiler**: Memory usage profiling
- **py-spy**: Production profiling without code changes
- **Warehouse query profilers**: Snowflake Query Profile, BigQuery Execution Details, Databricks Spark UI

**Useful libraries:**
- **tenacity**: Exponential backoff and retry logic for resilient I/O operations
- **orjson**: Faster JSON parsing (2-3x faster than standard library)
- **polars**: Fast dataframe library (alternative to pandas)
- **pyspark**: Distributed processing for large datasets

### Code Snippets

See `code_snippets/python-performance-optimization/` for complete, runnable examples:
- `profiling_timer.py`: Simple timing context manager
- `query_optimization_example.py`: Before/after query optimization patterns
- `bigquery_query_profiling_example.sql`: Complete BigQuery SQL example with procedurally generated data demonstrating query profiling and optimization
- `snowflake_query_profiling_example.sql`: Complete Snowflake SQL example (alternative version)
- `chunked_processing_example.py`: Memory-efficient data processing
- `exponential_backoff_example.py`: Retry logic with exponential backoff using tenacity

### Additional Reading

- [Python Performance Tips](https://wiki.python.org/moin/PythonSpeed/PerformanceTips)
- [Database Query Optimization Guides](https://docs.snowflake.com/en/user-guide/query-performance.html)
- [Profiling Python Code](https://docs.python.org/3/library/profile.html)

