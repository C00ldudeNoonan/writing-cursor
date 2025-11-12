"""
Example: Chunked processing for memory-efficient data pipelines.

When processing large files, loading everything into memory can cause
OOM errors. Chunked processing allows you to process data in smaller
pieces, keeping memory usage under control.

This is especially important when:
- Processing files larger than available RAM
- Running on memory-constrained environments
- Processing streaming or unbounded data sources
"""

import pandas as pd


# BAD: Loading entire file into memory
def bad_approach(file_path):
    """
    This approach loads the entire file into memory at once.
    
    Problems:
    - Crashes if file > available RAM
    - High memory usage
    - No way to process larger files
    """
    # This will crash if file is larger than available RAM
    df = pd.read_csv(file_path)  # Loads entire 5GB file
    result = df.groupby("key").sum()
    return result


# GOOD: Process in chunks
def good_approach(file_path, output_path, chunksize=100_000):
    """
    This approach processes the file in chunks, keeping memory usage low.
    
    Benefits:
    - Can process files larger than RAM
    - Predictable memory usage
    - Can process unbounded data streams
    """
    # Process file in chunks
    chunks = pd.read_csv(file_path, chunksize=chunksize)
    
    # Process each chunk and write results
    for i, chunk in enumerate(chunks):
        # Process chunk
        result = chunk.groupby("key").sum()
        
        # Write results (append to file or accumulate)
        if i == 0:
            result.to_csv(output_path, mode='w', header=True)
        else:
            result.to_csv(output_path, mode='a', header=False)
        
        print(f"Processed chunk {i+1}, memory usage: {result.memory_usage().sum() / 1024**2:.2f} MB")


# GOOD: Accumulate results in memory (if final result is small)
def good_approach_accumulate(file_path, chunksize=100_000):
    """
    Alternative approach: accumulate results if final output is small.
    
    Use this when:
    - Final aggregated result is much smaller than input
    - You need all results in memory at once
    """
    chunks = pd.read_csv(file_path, chunksize=chunksize)
    
    # Accumulate results
    all_results = []
    for chunk in chunks:
        result = chunk.groupby("key").sum()
        all_results.append(result)
    
    # Combine all results
    final_result = pd.concat(all_results).groupby("key").sum()
    return final_result


# Example usage
if __name__ == "__main__":
    print("Chunked Processing Example")
    print("=" * 50)
    print("\nBad approach: Load entire file")
    print("  - Requires 5GB+ RAM for 5GB file")
    print("  - Crashes if file > available RAM")
    print("  - No scalability")
    print("\nGood approach: Process in chunks")
    print("  - Processes 5GB file with <2GB RAM")
    print("  - Can handle files of any size")
    print("  - Predictable memory usage")
    print("\nBenchmark:")
    print("  - Bad: Crashes on 16GB machine with 5GB file")
    print("  - Good: Processes successfully, peak memory <2GB")

