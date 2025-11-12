"""
Simple timing context manager for profiling pipeline sections.

This is the simplest profiling approach that actually works. Use this to
identify where 90% of your pipeline runtime goes before diving into
micro-profiling.

Usage:
    with timer("Extract from API"):
        data = fetch_from_api()
    
    with timer("Transform with pandas"):
        df = transform(data)
"""

import time
from contextlib import contextmanager


@contextmanager
def timer(name):
    """
    Simple timing context manager for pipeline sections.
    
    Args:
        name: Descriptive name for the timed section
    
    Example:
        with timer("Database query"):
            results = db.execute_query("SELECT * FROM table")
    """
    start = time.perf_counter()
    yield
    duration = time.perf_counter() - start
    print(f"{name}: {duration:.2f}s")


# Example usage in a pipeline
if __name__ == "__main__":
    # Simulate a typical pipeline with timing
    import time as time_module
    
    with timer("Extract from API"):
        time_module.sleep(0.3)  # Simulate API call
    
    with timer("Transform with pandas"):
        time_module.sleep(2.1)  # Simulate pandas operations
    
    with timer("Load to warehouse"):
        time_module.sleep(47.8)  # Simulate database load
    
    print("\nThe bottleneck is obvious: Load to warehouse takes 47.8s")
    print("This is your problem—not the Python code.")

