"""
Example: Query optimization before Python optimization.

This demonstrates why database query optimization often yields
10-100x improvements compared to Python code optimization.

Before: Full table scan, no partitioning
After: Partition pruning, proper clustering
"""

# Example showing the difference between bad and good query patterns

# BAD: Loading all data, filtering in Python
def bad_approach():
    """
    This approach loads all data from the warehouse, then filters in Python.
    This is slow because:
    1. All data must be transferred over the network
    2. All data must be loaded into memory
    3. Filtering happens in Python, not in the warehouse
    """
    # Pseudo-code example
    query = "SELECT * FROM huge_fact_table"  # 10GB of data
    df = warehouse.execute(query)  # Loads all 10GB
    filtered_df = df[df["date"] == "2024-01-01"]  # Filters to 10MB in Python
    return filtered_df


# GOOD: Push filter down to storage layer
def good_approach():
    """
    This approach pushes the filter to the warehouse/storage layer.
    Benefits:
    1. Only relevant data is transferred
    2. Only relevant data is loaded into memory
    3. Filtering happens where data lives (much faster)
    """
    # Pseudo-code example
    query = """
        SELECT * 
        FROM huge_fact_table 
        WHERE date = '2024-01-01'
    """
    # Or even better, use partition pruning:
    df = spark.read.parquet("s3://huge-dataset/date=2024-01-01/")  # Only reads 10MB
    return df


# Real benchmark example:
# Before: 8 minutes, 120 credits (Snowflake), 10GB transferred
# After: 45 seconds, 12 credits, 10MB transferred
# Python code change: zero lines
# Improvement: 10x faster, 10x cheaper

if __name__ == "__main__":
    print("Query Optimization Example")
    print("=" * 50)
    print("\nBad approach: Load all data, filter in Python")
    print("  - Transfers 10GB over network")
    print("  - Loads 10GB into memory")
    print("  - Filters to 10MB in Python")
    print("\nGood approach: Push filter to storage layer")
    print("  - Only transfers 10MB")
    print("  - Only loads 10MB into memory")
    print("  - Filtering happens at storage layer")
    print("\nResult: 100-1000x faster, zero Python code changes")

