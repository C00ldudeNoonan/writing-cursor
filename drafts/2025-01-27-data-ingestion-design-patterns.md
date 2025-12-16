---
title: "Data Ingestion Patterns: When to Use Push, Pull, and Poll (With Real Examples)"
slug: data-ingestion-design-patterns
date: 2025-01-27
author: [Name]
tags: [data-engineering, ingestion, architecture, patterns, dagster]
category: Engineering
status: draft
target_audience: intermediate
estimated_read_time: 18min
---

# Data Ingestion Patterns: When to Use Push, Pull, and Poll (With Real Examples)

## The Ingestion Problem

You're building a data platform. You've got your warehouse, your transformation layer, your orchestration tool. But before any of that matters, you need to get data into the system. And that's where things get messy.

A SaaS provider sends you daily transaction logs via webhook. A partner database needs nightly extracts. Your own application generates events that should flow into analytics. Each source has different requirements, different schedules, different failure modes. Without a clear pattern, you end up with a patchwork of custom scripts, inconsistent error handling, and no visibility into what's actually happening.

**The problem:** Most teams treat ingestion as an afterthought, building one-off solutions that don't scale. When a source changes its API, when a partner misses a delivery, when you need to backfill historical data—you're stuck debugging custom code instead of leveraging proven patterns.

**This post gives you a framework for choosing and implementing ingestion patterns**—so you can build reliable, maintainable data pipelines that actually work in production.

---

## The Problem/Context: Why Ingestion Patterns Matter

### The Foundation of Everything

Data ingestion is the entry point for your entire data platform. Every downstream operation—transformation, modeling, analytics—depends on data arriving reliably, on time, and in the right format. Get ingestion wrong, and you're fighting fires downstream forever.

But here's what makes it tricky: ingestion isn't just about moving bytes. It's about coordinating between systems you don't control, handling failures gracefully, maintaining state across retries, and ensuring data quality from day one. The pattern you choose determines how much of this complexity you own versus how much you push to the source system.

### The Three Fundamental Patterns

Most data ingestion approaches fall into three fundamental patterns: **Push**, **Pull**, and **Poll**. Each reflects a different approach to data flow, ownership, and operational responsibility.

**Push-based ingestion:** The source system initiates the transfer. You're the passive receiver. This works great when you have contractual agreements with data providers, but you give up control over timing and volume.

**Pull-based ingestion:** Your platform initiates the transfer. You control schedules, data windows, and backfills. This is the default for most data engineering teams, but it requires source systems to expose APIs or support queries.

**Polling-based ingestion:** You frequently check for new data, requesting only changes since the last check. This enables near real-time architectures but adds complexity around state management and duplicate handling.

The pattern you choose isn't just a technical decision—it shapes your operational model, your failure recovery strategy, and your ability to scale to new sources.

### Why This Matters Now

Modern data platforms ingest from dozens of sources: SaaS tools, partner databases, internal applications, streaming services. Without consistent patterns, you end up with:

- **Inconsistent error handling:** Some sources retry automatically, others fail silently
- **No visibility:** Different monitoring approaches for each source
- **Maintenance burden:** Custom code for every integration
- **Data quality issues:** Inconsistent validation and schema management

The right pattern, applied consistently, gives you reliability, observability, and maintainability. The wrong pattern—or no pattern at all—gives you technical debt and operational headaches.

---

## The Framework/Solution: Understanding Push, Pull, and Poll

### Push-Based Ingestion

In push-based ingestion, the data producer initiates the transfer, sending data to your platform without an explicit request. The source system controls timing, volume, and format.

**When to use push:**
- You have contractual agreements with data providers
- Sources can deliver data via webhooks or direct API calls
- Real-time or near real-time delivery is required
- You want to minimize compute costs (source pays for delivery)

**Advantages:**
- Immediate delivery when data is available
- Source system controls timing and cadence
- Lower compute costs (no polling overhead)
- Works well for event-driven architectures

**Challenges:**
- Less control over timing and volume
- Must handle bursts and spikes gracefully
- Schema drift from source changes
- Requires robust error handling and idempotency

**Example scenario:** A logistics company receives shipping manifests from partners as soon as cargo enters their system. Each shipment triggers a webhook payload delivered to the company's endpoint. Without visibility into partner schedules, the platform must continuously process incoming data and handle potential message bursts during peak periods.

### Pull-Based Ingestion

Pull-based ingestion is controlled by your platform. You initiate the import process, requesting data from the source at regular intervals or on-demand.

**When to use pull:**
- You need control over schedules and data windows
- Source systems provide APIs or support direct queries
- Historical backfills and retroactive corrections are common
- Data freshness requirements are predictable

**Advantages:**
- Full control over timing, volume, and scope
- Easy to implement backfills and replays
- Standardized scheduling and error handling
- Works well with batch processing architectures

**Challenges:**
- Must handle duplicate data if reprocessing
- Risk of missing records due to scheduling issues
- Requires explicit tracking of extracted data
- Source system must be queryable or expose APIs

**Example scenario:** A retail data team extracts sales records from franchise databases every midnight. By scheduling jobs at specific intervals and checkpointing the last successfully processed record, they ensure completeness without unnecessary resource usage.

### Polling-Based Ingestion

Polling combines push and pull: you frequently check for new data, but request only changes or updates since the last check rather than entire datasets.

**When to use polling:**
- Near real-time or event-driven responsiveness is required
- Working with message queues (Kafka, Pulsar) or change data capture (CDC)
- Need precise control over data flow with low latency
- Source systems support incremental queries or event streams

**Advantages:**
- Responsive architectures with low end-to-end latency
- Precise control over data flow
- Efficient processing (only new data)
- Works well with streaming and event-driven architectures

**Challenges:**
- Must reliably record state (offsets, timestamps, markers)
- Handle missed or duplicate messages
- Manage variations in poll intervals or failures
- More complex than simple pull patterns

**Example scenario:** A fraud detection platform ingests transaction events from a Kafka stream. The system maintains a rolling window of processed messages based on message offsets, enabling continuous ingestion and analysis with high resilience to interruptions or temporary outages.

---

## Practical Implementation: Building Ingestion Patterns with Dagster

### Setting Up Push-Based Ingestion

Push-based ingestion in Dagster typically involves exposing an API endpoint that receives data from external sources. You'll use Dagster's resources to handle incoming requests and assets to process the data.

```python
from dagster import asset, AssetExecutionContext, Definitions, resource
from dagster_webserver import DagsterWebserver
import json
from typing import Dict, Any

# Resource for handling incoming webhook data
@resource
def webhook_storage(context):
    """Storage for incoming webhook payloads."""
    return {"pending": []}

# Asset that processes pushed data
@asset
def process_webhook_data(
    context: AssetExecutionContext,
    webhook_storage: Dict[str, Any]
) -> Dict[str, Any]:
    """Process data received via webhook push."""
    # In production, this would read from a queue or storage
    # For this example, we simulate processing pending payloads
    processed = []
    
    for payload in webhook_storage.get("pending", []):
        # Validate schema
        if not payload.get("timestamp") or not payload.get("data"):
            context.log.warning(f"Invalid payload: {payload}")
            continue
        
        # Process and validate
        processed.append({
            "id": payload.get("id"),
            "timestamp": payload.get("timestamp"),
            "processed_at": context.run.run_id,
        })
    
    context.log.info(f"Processed {len(processed)} webhook payloads")
    return {"processed": processed, "count": len(processed)}
```

**Key considerations:**
- Implement idempotency using unique identifiers from source
- Use queues or storage buffers to handle bursts
- Validate schema and data quality at ingestion time
- Log all incoming payloads for observability

### Setting Up Pull-Based Ingestion

Pull-based ingestion gives you full control. You schedule assets to run at specific intervals, query source systems, and track what you've already processed.

```python
from dagster import asset, AssetExecutionContext, Definitions, Config
from dagster import schedule, RunRequest
from datetime import datetime, timedelta
import pandas as pd
from typing import Optional

class PullIngestionConfig(Config):
    """Configuration for pull-based ingestion."""
    source_api_url: str
    start_date: Optional[str] = None
    end_date: Optional[str] = None

@asset
def extract_source_data(
    context: AssetExecutionContext,
    config: PullIngestionConfig
) -> pd.DataFrame:
    """Pull data from source system via API."""
    # Determine date range (default to last 24 hours)
    end_date = datetime.now()
    start_date = end_date - timedelta(days=1)
    
    if config.start_date:
        start_date = datetime.fromisoformat(config.start_date)
    if config.end_date:
        end_date = datetime.fromisoformat(config.end_date)
    
    context.log.info(f"Pulling data from {start_date} to {end_date}")
    
    # In production, this would query the actual API
    # For this example, we simulate API response
    import requests
    response = requests.get(
        config.source_api_url,
        params={
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
        }
    )
    response.raise_for_status()
    
    data = response.json()
    df = pd.DataFrame(data)
    
    context.log.info(f"Extracted {len(df)} records")
    return df

@asset(deps=[extract_source_data])
def validate_extracted_data(
    context: AssetExecutionContext,
    extract_source_data: pd.DataFrame
) -> pd.DataFrame:
    """Validate and clean extracted data."""
    # Check completeness
    required_columns = ["id", "timestamp", "value"]
    missing = [col for col in required_columns if col not in extract_source_data.columns]
    if missing:
        raise ValueError(f"Missing required columns: {missing}")
    
    # Check for duplicates
    duplicates = extract_source_data.duplicated(subset=["id"])
    if duplicates.any():
        context.log.warning(f"Found {duplicates.sum()} duplicate records")
        extract_source_data = extract_source_data.drop_duplicates(subset=["id"])
    
    # Validate data types
    extract_source_data["timestamp"] = pd.to_datetime(extract_source_data["timestamp"])
    
    context.log.info(f"Validated {len(extract_source_data)} records")
    return extract_source_data

# Schedule to run daily at midnight
@schedule(
    job=Definitions(assets=[extract_source_data, validate_extracted_data]).get_all_job_defs()[0],
    cron_schedule="0 0 * * *",
)
def daily_pull_schedule(context):
    """Schedule daily data pulls."""
    return RunRequest(
        run_key=f"daily-pull-{context.scheduled_execution_time.strftime('%Y%m%d')}",
        tags={"source": "external_api", "pattern": "pull"},
    )
```

**Key considerations:**
- Track last processed timestamp or ID to avoid duplicates
- Implement incremental extraction when possible
- Handle API rate limits and retries
- Use Dagster's scheduling for predictable cadence

### Setting Up Polling-Based Ingestion

Polling requires maintaining state between runs. You'll track offsets, timestamps, or unique markers to ensure you only process new data.

```python
from dagster import asset, AssetExecutionContext, Definitions, Config
from dagster import sensor, RunRequest, SkipReason
from datetime import datetime
from typing import Optional, Dict, Any

class PollingConfig(Config):
    """Configuration for polling-based ingestion."""
    kafka_topic: str
    consumer_group: str
    poll_interval_seconds: int = 60

@asset
def poll_kafka_events(
    context: AssetExecutionContext,
    config: PollingConfig
) -> Dict[str, Any]:
    """Poll Kafka topic for new events since last checkpoint."""
    # In production, use kafka-python or confluent-kafka
    # For this example, we simulate polling
    
    # Load last processed offset from storage
    # In production, use Dagster's asset materialization metadata or external storage
    last_offset = context.instance.get_event_records(
        of_type="ASSET_MATERIALIZATION",
        asset_key=context.asset_key,
        limit=1
    )
    
    start_offset = 0
    if last_offset:
        # Extract offset from last materialization metadata
        metadata = last_offset[0].event_log_entry.dagster_event.event_specific_data.materialization.metadata
        start_offset = int(metadata.get("last_offset", {}).value) + 1
    
    context.log.info(f"Polling from offset {start_offset}")
    
    # Poll for new messages
    # In production, this would use Kafka consumer
    from kafka import KafkaConsumer
    consumer = KafkaConsumer(
        config.kafka_topic,
        group_id=config.consumer_group,
        bootstrap_servers=['localhost:9092'],
        auto_offset_reset='earliest',
        enable_auto_commit=False,
    )
    
    # Seek to last processed offset
    consumer.seek_to_end()
    # For this example, we simulate getting new messages
    messages = []
    for message in consumer:
        if message.offset < start_offset:
            continue
        messages.append({
            "offset": message.offset,
            "value": message.value.decode('utf-8'),
            "timestamp": message.timestamp,
        })
        if len(messages) >= 100:  # Batch size
            break
    
    consumer.close()
    
    if not messages:
        context.log.info("No new messages")
        return {"messages": [], "last_offset": start_offset - 1}
    
    last_processed_offset = messages[-1]["offset"]
    context.log.info(f"Processed {len(messages)} messages, last offset: {last_processed_offset}")
    
    return {
        "messages": messages,
        "last_offset": last_processed_offset,
        "count": len(messages),
    }

@sensor(
    job=Definitions(assets=[poll_kafka_events]).get_all_job_defs()[0],
    minimum_interval_seconds=60,
)
def kafka_polling_sensor(context):
    """Sensor that triggers polling at regular intervals."""
    # Check if there's new data to process
    # In production, you might check Kafka lag or other indicators
    return RunRequest(
        run_key=f"poll-{int(datetime.now().timestamp())}",
        tags={"source": "kafka", "pattern": "poll"},
    )
```

**Key considerations:**
- Maintain state reliably (offsets, timestamps, markers)
- Handle duplicate messages gracefully
- Implement idempotency at the message level
- Use sensors for responsive polling intervals

---

## Case Studies: Real-World Pattern Applications

### Case Study 1: Subscription Analytics SaaS

**Problem:** A subscription analytics SaaS needs to ingest customer usage data from multiple billing platforms. Some partners offer webhook delivery, others only provide monthly CSV exports via SFTP.

**Solution:** They implemented a hybrid approach:
- **Push pattern** for partners with webhooks: Real-time delivery with immediate processing
- **Pull pattern** for SFTP partners: Scheduled nightly jobs to fetch CSV files
- **Poll pattern** for real-time analytics: Transitioning to Kafka message queues for transaction events

**Impact:**
- Reduced data latency from 24 hours to minutes for webhook sources
- Standardized error handling and observability across all sources
- Enabled real-time analytics for high-value customers

**Lesson:** Don't force one pattern. Match the pattern to the source system's capabilities and your business requirements.

### Case Study 2: Global Retail Chain

**Problem:** A global retail chain extracts point-of-sale data from regional databases nightly. As demand grows for real-time inventory visibility, the architecture needs to evolve.

**Solution:** They maintained pull-based ingestion for historical data and batch processing, but added polling against a cloud-based event bus for real-time inventory updates.

**Impact:**
- Warehouse restocking triggered by new events within minutes
- Maintained reliable batch processing for financial reporting
- Ensured idempotency across both patterns to prevent duplicate sales

**Lesson:** Patterns can coexist. Use pull for batch, poll for real-time, and ensure idempotency across both.

### Case Study 3: Digital Advertising Network

**Problem:** An advertising network combines impression logs (pushed as files) with campaign spend updates (available via API) and needs to ensure data consistency.

**Solution:** 
- **Push pattern** for impression logs: Ad servers push logs to cloud storage as files
- **Pull pattern** for campaign spend: Scheduled API calls every five minutes
- Explicit time windows and cursors to guarantee consistent loads

**Impact:**
- Eliminated data alignment issues between impression and spend data
- Reduced processing time by 40% through optimized scheduling
- Improved data quality through consistent validation

**Lesson:** When combining patterns, use explicit time windows and cursors to maintain consistency across sources.

---

## Decision Framework: Choosing the Right Pattern

### When to Use Push

Choose push when:
- Source systems can deliver data proactively (webhooks, direct API calls)
- You have contractual agreements with data providers
- Real-time or near real-time delivery is required
- You want to minimize compute costs (source pays for delivery)

**Trade-offs:** Less control over timing, must handle bursts, requires robust error handling.

### When to Use Pull

Choose pull when:
- You need full control over schedules and data windows
- Source systems provide APIs or support direct queries
- Historical backfills and retroactive corrections are common
- Data freshness requirements are predictable

**Trade-offs:** Must handle duplicates, risk of missing records, requires explicit tracking.

### When to Use Poll

Choose poll when:
- Near real-time or event-driven responsiveness is required
- Working with message queues or change data capture
- Need precise control over data flow with low latency
- Source systems support incremental queries or event streams

**Trade-offs:** More complex state management, must handle duplicates, requires reliable checkpointing.

### Hybrid Approaches

Most production systems use multiple patterns:
- **Push for real-time events:** Webhooks, streaming data
- **Pull for batch processing:** Scheduled extracts, API polling
- **Poll for event streams:** Kafka, CDC, message queues

The key is consistency: use the same error handling, observability, and idempotency patterns across all approaches.

---

## Best Practices and Common Pitfalls

### Idempotency: The Foundation of Reliable Ingestion

Idempotency—the guarantee that processing the same input multiple times yields identical results—is essential regardless of pattern. Without it, retries, out-of-order delivery, or operator-initiated reprocessing can corrupt downstream data.

**How to implement:**
- Track natural or synthetic keys (transaction IDs, timestamps)
- Use window boundaries for batch processing
- Implement deduplication logic that excludes already-processed records
- Test idempotency explicitly: run the same ingestion twice and verify identical results

**Common pitfall:** Assuming your source system guarantees uniqueness. Always implement idempotency at the ingestion layer, even if the source claims to be idempotent.

### Schema Management

Schema drift—unexpected format changes from source systems—breaks downstream pipelines. Proactive schema management prevents this.

**How to implement:**
- Validate schemas at ingestion time
- Use schema registries for contract enforcement
- Log schema changes and alert on unexpected modifications
- Version your schemas and handle migrations gracefully

**Common pitfall:** Assuming schemas never change. They always do, especially with external sources.

### Observability and Monitoring

You can't fix what you can't see. Detailed logging, metric tracking, and failure alerting should cover all ingestion stages.

**What to monitor:**
- Ingestion volume and latency
- Error rates and failure modes
- Schema validation failures
- Duplicate detection rates
- Source system availability

**Common pitfall:** Only monitoring success/failure. Monitor data quality, latency, and volume trends to catch issues before they become problems.

### Error Handling and Recovery

Ingestion failures are inevitable. Design for graceful degradation and easy recovery.

**How to implement:**
- Implement exponential backoff for retries
- Use dead-letter queues for unprocessable messages
- Support manual backfills and replays
- Log all failures with sufficient context for debugging

**Common pitfall:** Failing silently or losing data on errors. Always log failures and provide recovery mechanisms.

---

## Closing: Building Reliable Ingestion

Data ingestion patterns aren't just technical choices—they shape your operational model, your ability to scale, and your team's quality of life. Push, pull, and poll each have their place, and the best platforms use all three strategically.

The pattern you choose determines how much complexity you own versus how much you push to source systems. But regardless of pattern, the fundamentals remain: idempotency, schema management, observability, and error handling.

**Three things to do this week:**

1. **Audit your current ingestion:** Map existing sources to push, pull, or poll patterns. Identify inconsistencies and technical debt.

2. **Implement idempotency:** Add deduplication logic to at least one ingestion pipeline. Test it by running the same ingestion twice.

3. **Add observability:** Instrument one ingestion pipeline with detailed logging and metrics. Use it to identify bottlenecks and failure modes.

Start with one pattern, get it right, then apply the same principles to the next source. Consistency beats perfection—a reliable pull pattern is better than a fragile hybrid approach.

Your data platform is only as good as its ingestion layer. Get the patterns right, and everything downstream becomes easier.

---

## Appendix: Resources

### Code Snippets

See `blog-code-snippets/data-ingestion-design-patterns/` for a complete, runnable Dagster project demonstrating all ingestion patterns.

**Project Structure:**
- `defs.py`: Main Definitions export (run with `dagster dev -f defs.py`)
- `assets/push_webhook_ingestion.py`: Push-based ingestion pattern
- `assets/pull_api_ingestion.py`: Pull-based ingestion pattern with scheduling
- `assets/poll_kafka_ingestion.py`: Polling-based ingestion pattern with sensors
- `assets/idempotency_patterns.py`: Common idempotency implementations
- `resources/mock_apis.py`: Shared mock API clients and webhook handlers

**Running the Project:**
```bash
cd blog-code-snippets/data-ingestion-design-patterns
uv pip install -e .
dagster dev -f defs.py
```

This starts the Dagster UI where you can explore all ingestion patterns, view schedules and sensors, and materialize assets to see how each pattern works.

### Additional Reading

- [Dagster Documentation: Assets and Resources](https://docs.dagster.io/concepts/assets)
- [Data Ingestion Best Practices](https://docs.dagster.io/guides/dagster/best-practices)
- [Idempotency in Distributed Systems](https://en.wikipedia.org/wiki/Idempotence)

### Tools Mentioned

- **Dagster**: Orchestration platform for data pipelines
- **Kafka**: Distributed event streaming platform
- **dbt**: Transformation layer for analytics
- **Great Expectations**: Data quality validation framework

