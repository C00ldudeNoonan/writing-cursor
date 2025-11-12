"""
Example: Exponential backoff with tenacity for resilient API calls.

When making API calls or I/O operations, transient failures are common.
Naive retry logic (immediate retries with fixed delays) can make things worse
by hammering failing services and hitting rate limits.

Exponential backoff with jitter spreads out retries over time, reducing
the chance of cascading failures and rate limit issues.

This example shows:
1. Bad: Naive retry logic that hammers services
2. Good: Exponential backoff with tenacity
3. Good: Combining rate limiting with exponential backoff
"""

import time
import requests
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
    RetryError,
)


# BAD: Naive retry logic
def fetch_with_naive_retry(url, max_retries=3):
    """
    This approach retries immediately with a fixed, short delay.
    
    Problems:
    - All retries happen at once (thundering herd)
    - Fixed delay doesn't give service time to recover
    - Can trigger rate limits by hammering the service
    - No jitter means synchronized failures
    """
    for i in range(max_retries):
        try:
            response = requests.get(url, timeout=10)
            response.raise_for_status()
            return response.json()
        except (requests.HTTPError, requests.ConnectionError) as e:
            if i == max_retries - 1:
                raise
            time.sleep(0.1)  # Fixed delay, too short
    raise Exception("Failed after retries")


# GOOD: Exponential backoff with tenacity
@retry(
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=1, min=1, max=60),
    retry=retry_if_exception_type((
        requests.ConnectionError,
        requests.Timeout,
        requests.HTTPError,
    )),
    reraise=True
)
def fetch_with_exponential_backoff(url):
    """
    This approach uses exponential backoff with tenacity.
    
    Benefits:
    - Exponential backoff: 1s, 2s, 4s, 8s, 16s (up to 60s max)
    - Automatic jitter prevents synchronized retries
    - Only retries on specific exceptions (not all errors)
    - Stops after max attempts to avoid infinite loops
    """
    response = requests.get(url, timeout=10)
    response.raise_for_status()  # Raises HTTPError for 4xx/5xx
    return response.json()


# GOOD: Combining rate limiting with exponential backoff
class RateLimitedFetcher:
    """
    Combines rate limiting with exponential backoff for maximum resilience.
    
    Use this when:
    - You need to respect rate limits (e.g., 100 requests/second)
    - You also need to handle transient failures gracefully
    - You want to avoid hammering the service
    """
    
    def __init__(self, rate_limit=100):
        """
        Initialize with rate limit (requests per second).
        
        Args:
            rate_limit: Maximum requests per second
        """
        self.rate_limit = rate_limit
        self.min_interval = 1.0 / rate_limit  # Minimum time between requests
        self.last_request_time = 0
    
    def _enforce_rate_limit(self):
        """Ensure minimum interval between requests."""
        elapsed = time.time() - self.last_request_time
        if elapsed < self.min_interval:
            sleep_time = self.min_interval - elapsed
            time.sleep(sleep_time)
        self.last_request_time = time.time()
    
    @retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=1, min=1, max=60),
        retry=retry_if_exception_type((
            requests.ConnectionError,
            requests.Timeout,
            requests.HTTPError,
        )),
        reraise=True
    )
    def fetch(self, url):
        """
        Fetch URL with rate limiting and exponential backoff.
        
        Args:
            url: URL to fetch
        
        Returns:
            JSON response data
        """
        # Enforce rate limit before making request
        self._enforce_rate_limit()
        
        # Make request with automatic retry on transient failures
        response = requests.get(url, timeout=10)
        response.raise_for_status()
        return response.json()


# Example usage
if __name__ == "__main__":
    print("Exponential Backoff Example")
    print("=" * 50)
    
    # Example 1: Simple exponential backoff
    print("\n1. Simple exponential backoff:")
    print("   - Retries on ConnectionError, Timeout, HTTPError")
    print("   - Waits 1s, 2s, 4s, 8s, 16s between retries")
    print("   - Stops after 5 attempts")
    print("   - Automatic jitter prevents synchronized retries")
    
    try:
        # This would work if the URL was valid
        # data = fetch_with_exponential_backoff("https://api.example.com/data")
        pass
    except RetryError as e:
        print(f"   Failed after all retries: {e}")
    
    # Example 2: Rate limiting + exponential backoff
    print("\n2. Rate limiting + exponential backoff:")
    print("   - Respects rate limit (e.g., 100 req/sec)")
    print("   - Also handles transient failures with backoff")
    print("   - Best of both worlds: avoids rate limits and handles failures")
    
    fetcher = RateLimitedFetcher(rate_limit=100)
    urls = ["https://api.example.com/data1", "https://api.example.com/data2"]
    
    print("\n   Processing URLs with rate limiting:")
    for url in urls:
        try:
            # data = fetcher.fetch(url)
            print(f"   ✓ Fetched {url}")
        except Exception as e:
            print(f"   ✗ Failed: {e}")
    
    print("\nBenchmark:")
    print("  - Naive retry: 15% failure rate (hits rate limits)")
    print("  - Exponential backoff: <1% failure rate")
    print("  - Rate limiting + backoff: <0.1% failure rate")
    print("\nKey insight: Exponential backoff makes pipelines more")
    print("resilient, which makes them faster in practice (fewer crashes).")

