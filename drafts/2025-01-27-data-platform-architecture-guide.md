---
title: "How to Build a Data Platform That Actually Scales: Architecture Patterns and Best Practices"
slug: data-platform-architecture-guide
date: 2025-01-27
author: [Name]
tags: [data-engineering, architecture, platform, dagster, best-practices]
category: Engineering
status: draft
target_audience: intermediate
estimated_read_time: 20min
---

# How to Build a Data Platform That Actually Scales: Architecture Patterns and Best Practices

## The Platform Problem

You're a data engineer at a growing company. You started with a few Python scripts that move CSV files into a database. It worked. Then you added more sources. Then you added transformations. Then you added scheduling. Now you have dozens of scripts, inconsistent error handling, no visibility into what's running, and every new data source feels like a special case.

You know you need a proper data platform, but where do you start? What patterns should you follow? How do you balance flexibility with standardization? And most importantly, how do you build something that actually scales?

**The problem:** Most teams build data platforms reactively, adding tools and patterns as needs arise. This leads to fragmentation, inconsistent standards, and maintenance burdens that slow down the entire organization.

**This post gives you a framework for architecting a data platform**—so you can build something that scales with your business, not against it.

---

## The Problem/Context: Why Platform Architecture Matters

### From Scripts to Platform

Early on, organizations operate a few manual scripts or basic automation tasks to handle data movement. A small set of Python scripts might move CSV exports from cloud storage into a database nightly. It works. Until it doesn't.

As the business scales—more datasets, tighter SLAs, higher volumes—this ad-hoc arrangement proves unsustainable. The number of tools, pipelines, users, and requirements increases, spurring the need for a centralized platform. This standardization offers greater consistency, easier maintenance, and clearer ownership, all of which become vital as the company's data needs expand.

### The Fragmentation Problem

Modern data stacks often involve a constellation of highly specialized tools rather than a single monolithic system. While this unbundling provides flexibility, it can also lead to fragmentation, inconsistent standards, and greater maintenance burdens.

Consider a fintech startup that automates data ingestion from multiple banking partners. Without a unified platform, different data engineers might push scripts to various locations, monitor jobs through unique dashboards, or apply different standards for data quality. This results in fragmented visibility and frequent operational pain points.

By adopting a centralized control plane—through an orchestrator like Dagster or Airflow—they can standardize scheduling, error handling, alerting, and lineage tracking, reducing risk and supporting compliance requirements.

### The Architecture Decision

A robust data platform architecture scales alongside the business and adapts to evolving requirements. Early choices in platform design shape the platform's flexibility, risk of vendor lock-in, and maintenance complexity over time.

The architecture you choose determines:
- **How easily you can add new tools** (composability)
- **How well you can adapt to changing requirements** (extensibility)
- **How much vendor lock-in you accept** (portability)
- **How much operational overhead you create** (maintainability)

Get it right, and your platform becomes a competitive advantage. Get it wrong, and it becomes technical debt that slows everything down.

---

## The Framework/Solution: Core Platform Principles

### Centralization, Control, and Developer Experience

Modern data platforms need a unified control plane that orchestrates workflows, catalogs assets, manages data quality, and surfaces observability tooling, all from a single interface.

**Why centralization matters:**
- **Consistent standards:** Same error handling, logging, and monitoring across all pipelines
- **Unified observability:** One place to see what's running, what's failing, and why
- **Simplified operations:** Standardized practices reduce cognitive load
- **Better collaboration:** Shared patterns and reusable workflows

**Developer experience improvements:**
- Standardized practices reduce onboarding time
- Reusable workflows eliminate duplicated effort
- Code encapsulation makes pipelines easier to understand
- Shared observability increases data trust

### Composability and Extensibility

A composable data platform is built around loosely coupled, interchangeable components instead of rigid, tightly integrated solutions. This philosophy means that new tools or subsystems can be integrated without disrupting existing flows.

**Example:** A media analytics firm initially uses BigQuery as their warehouse and Cloud Composer for orchestration. Later, increased costs prompt them to transition storage to S3 files and use Spark for large-scale processing. Because their ingestion, orchestration, and cataloging functions are separated by abstraction, this transition only involves adjusting configuration and plugin modules, rather than rebuilding end-to-end pipelines.

**Key principles:**
- **Abstraction layers:** Separate concerns (orchestration, storage, transformation)
- **Standard interfaces:** Use consistent patterns for integration
- **Plugin architecture:** Make it easy to swap components
- **Configuration over code:** Externalize decisions that might change

### Key Platform Capabilities

A mature data platform typically includes the following core capabilities:

**Orchestration:** Automating and tracking pipelines and workflows. Tools like Dagster, Airflow, or Prefect provide scheduling, dependency management, and observability.

**Ingestion:** Bringing in data from various source types. This includes APIs, databases, files, and streaming sources. Patterns include push, pull, and poll approaches.

**Data Cataloging:** Recording data lineage, schema, and business meaning. Tools like DataHub, Amundsen, or built-in cataloging help teams discover and understand data.

**Transformation:** Processing and preparing data for consumption. Tools like dbt, Spark, or custom Python transformations handle business logic.

**Storage:** Durable, scalable repositories for raw and processed data. This includes data warehouses (Snowflake, BigQuery), data lakes (S3, GCS), or hybrid approaches.

**Replication:** Copying data reliably across systems. This includes CDC tools, ETL pipelines, or managed replication services.

**Observability:** Monitoring the health, freshness, and reliability of data and pipelines. This includes logging, metrics, alerting, and data quality monitoring.

**Data Versioning:** Managing changes and history within datasets. This enables reproducibility and rollback capabilities.

Organizations may use a combination of open-source tools, cloud-native solutions, and vendor platforms to fulfill these needs. For example, a retail startup might use Fivetran for ingestion, dbt for transformations, Snowflake for storage, and Monte Carlo or Datafold for observability, all coordinated through Dagster or Prefect.

---

## Practical Implementation: Building with Dagster

### Setting Up a Composable Platform

Dagster provides a unified control plane for data platforms, enabling you to build composable, extensible architectures. Here's how to structure a platform using Dagster's Software-Defined Assets.

```python
from dagster import asset, AssetExecutionContext, Definitions, Config
from dagster_dbt import DbtCliResource, dbt_assets
from dagster_snowflake import SnowflakeResource
from typing import Dict, Any
import pandas as pd

# Resources define reusable connections
snowflake = SnowflakeResource(
    account="your_account",
    user="your_user",
    password="your_password",
    database="analytics",
    schema="raw",
)

dbt_resource = DbtCliResource(
    project_dir="path/to/dbt/project",
    profiles_dir="path/to/dbt/profiles",
)

# Assets define your data pipeline
@asset
def raw_customer_data(
    context: AssetExecutionContext,
    snowflake: SnowflakeResource,
) -> pd.DataFrame:
    """Ingest raw customer data from source system."""
    # In production, this would query your source system
    query = "SELECT * FROM source_system.customers"
    
    with snowflake.get_connection() as conn:
        df = pd.read_sql(query, conn)
    
    context.log.info(f"Ingested {len(df)} customer records")
    return df

@asset(deps=[raw_customer_data])
def validated_customer_data(
    context: AssetExecutionContext,
    raw_customer_data: pd.DataFrame,
) -> pd.DataFrame:
    """Validate and clean customer data."""
    # Data quality checks
    if raw_customer_data.empty:
        raise ValueError("No customer data found")
    
    # Remove duplicates
    df = raw_customer_data.drop_duplicates(subset=["customer_id"])
    
    # Validate required fields
    required_fields = ["customer_id", "email", "created_at"]
    missing = [f for f in required_fields if f not in df.columns]
    if missing:
        raise ValueError(f"Missing required fields: {missing}")
    
    context.log.info(f"Validated {len(df)} customer records")
    return df

# dbt transformations
@dbt_assets(manifest=dbt_resource.get_manifest())
def dbt_transformations(context: AssetExecutionContext, dbt: DbtCliResource):
    """Run dbt transformations."""
    yield from dbt.cli(["run"], context=context).stream()

# Definitions tie everything together
defs = Definitions(
    assets=[raw_customer_data, validated_customer_data, dbt_transformations],
    resources={
        "snowflake": snowflake,
        "dbt": dbt_resource,
    },
)
```

**Key benefits:**
- **Unified interface:** All pipelines visible in one place
- **Dependency management:** Dagster handles execution order
- **Observability:** Built-in logging, metrics, and lineage
- **Composability:** Easy to add new assets and resources

### Implementing Different Architectural Patterns

#### Traditional ETL (Extract-Transform-Load)

In ETL, data is pulled from source, transformed en route, and then written to the target system in its final, consumer-ready form.

```python
@asset
def extract_sales_data(
    context: AssetExecutionContext,
    source_db,  # PostgresResource in production
) -> pd.DataFrame:
    """Extract sales data from source database."""
    query = """
        SELECT 
            sale_id,
            customer_id,
            product_id,
            amount,
            sale_date
        FROM sales
        WHERE sale_date >= CURRENT_DATE - INTERVAL '1 day'
    """
    
    with source_db.get_connection() as conn:
        df = pd.read_sql(query, conn)
    
    context.log.info(f"Extracted {len(df)} sales records")
    return df

@asset(deps=[extract_sales_data])
def transform_sales_data(
    context: AssetExecutionContext,
    extract_sales_data: pd.DataFrame,
) -> pd.DataFrame:
    """Transform sales data: aggregate by region."""
    # Group by region (assuming region comes from customer data)
    df = extract_sales_data.groupby("region").agg({
        "amount": "sum",
        "sale_id": "count",
    }).reset_index()
    
    df.columns = ["region", "total_revenue", "sale_count"]
    
    context.log.info(f"Transformed to {len(df)} regional summaries")
    return df

@asset(deps=[transform_sales_data])
def load_to_warehouse(
    context: AssetExecutionContext,
    transform_sales_data: pd.DataFrame,
    warehouse: SnowflakeResource,
) -> None:
    """Load transformed data to warehouse."""
    with warehouse.get_connection() as conn:
        transform_sales_data.to_sql(
            "regional_sales_summary",
            conn,
            if_exists="replace",
            index=False,
        )
    
    context.log.info("Loaded data to warehouse")
```

**Trade-off:** ETL reduces warehouse compute costs since only final results are stored, but it reduces future flexibility—raw data is discarded, constraining retrospective analyses.

#### Modern ELT (Extract-Load-Transform)

In ELT, data is ingested and loaded in its raw form first, with transformations occurring in the target system.

```python
@asset
def extract_raw_clickstream(
    context: AssetExecutionContext,
    source_api: HttpResource,
) -> pd.DataFrame:
    """Extract raw clickstream data from API."""
    response = source_api.get("/clickstream/events")
    df = pd.DataFrame(response.json())
    
    context.log.info(f"Extracted {len(df)} raw clickstream events")
    return df

@asset(deps=[extract_raw_clickstream])
def load_raw_to_warehouse(
    context: AssetExecutionContext,
    extract_raw_clickstream: pd.DataFrame,
    warehouse: SnowflakeResource,
) -> None:
    """Load raw data to warehouse (bronze layer)."""
    with warehouse.get_connection() as conn:
        extract_raw_clickstream.to_sql(
            "bronze_clickstream",
            conn,
            if_exists="append",
            index=False,
        )
    
    context.log.info("Loaded raw data to warehouse")

# Transformations happen in the warehouse via dbt
@dbt_assets(manifest=dbt_resource.get_manifest())
def transform_in_warehouse(context: AssetExecutionContext, dbt: DbtCliResource):
    """Transform data in warehouse using dbt."""
    # dbt models run SQL transformations in the warehouse
    yield from dbt.cli(["run", "--models", "silver_clickstream"], context=context).stream()
```

**Advantage:** ELT preserves raw data, enabling different teams to transform it independently for distinct business questions. Cloud warehouses make in-warehouse processing affordable at scale.

#### Data Lakehouse Architecture

The lakehouse architecture uses cloud object storage for raw and processed data, often pairing files in columnar formats (Parquet, Delta Lake) with metadata layers for ACID guarantees.

```python
from dagster_aws import S3Resource

@asset
def extract_sensor_data(
    context: AssetExecutionContext,
    source_api: HttpResource,
) -> pd.DataFrame:
    """Extract IoT sensor data."""
    response = source_api.get("/sensors/readings")
    df = pd.DataFrame(response.json())
    
    context.log.info(f"Extracted {len(df)} sensor readings")
    return df

@asset(deps=[extract_sensor_data])
def load_bronze_layer(
    context: AssetExecutionContext,
    extract_sensor_data: pd.DataFrame,
    s3: S3Resource,
) -> str:
    """Load raw data to S3 (bronze layer)."""
    import pyarrow.parquet as pq
    
    # Write to Parquet format
    s3_path = f"s3://data-lake/bronze/sensor_data/{context.run.run_id}.parquet"
    
    table = pa.Table.from_pandas(extract_sensor_data)
    pq.write_table(table, s3_path, filesystem=s3.get_filesystem())
    
    context.log.info(f"Loaded to bronze layer: {s3_path}")
    return s3_path

@asset(deps=[load_bronze_layer])
def process_silver_layer(
    context: AssetExecutionContext,
    load_bronze_layer: str,
    s3: S3Resource,
) -> str:
    """Process and clean data (silver layer)."""
    # In production, use Spark for large-scale processing
    # For this example, we show the pattern with pandas
    import pandas as pd
    
    # Read from bronze (in production, use Spark)
    # df = spark.read.parquet(load_bronze_layer)
    # For demo, we simulate reading
    df = pd.DataFrame()  # Would read from S3 in production
    
    # Clean and validate
    # df_clean = df.filter(df.temperature.isNotNull())
    # df_clean = df_clean.dropDuplicates(["sensor_id", "timestamp"])
    
    # Write to silver
    silver_path = f"s3://data-lake/silver/sensor_data/{context.run.run_id}.parquet"
    # df_clean.write.parquet(silver_path, mode="overwrite")
    
    context.log.info(f"Processed to silver layer: {silver_path}")
    return silver_path

@asset(deps=[process_silver_layer])
def aggregate_gold_layer(
    context: AssetExecutionContext,
    process_silver_layer: str,
    s3: S3Resource,
) -> str:
    """Aggregate data for consumption (gold layer)."""
    # In production, use Spark for aggregations
    # For this example, we show the pattern
    import pandas as pd
    
    # Read from silver (in production, use Spark)
    # df = spark.read.parquet(process_silver_layer)
    df = pd.DataFrame()  # Would read from S3 in production
    
    # Aggregate by region and hour
    # df_agg = df.groupBy("region", "hour").agg({
    #     "temperature": "avg",
    #     "humidity": "avg",
    # })
    
    # Write to gold
    gold_path = f"s3://data-lake/gold/sensor_summary/{context.run.run_id}.parquet"
    # df_agg.write.parquet(gold_path, mode="overwrite")
    
    context.log.info(f"Aggregated to gold layer: {gold_path}")
    return gold_path
```

**Medallion Architecture:** Bronze (raw), Silver (cleaned), Gold (curated) layers provide clear separation of concerns and enable smooth adaptation to evolving requirements.

---

## Case Studies: Real-World Platform Architectures

### Case Study 1: Lightweight Data Lake for E-commerce SaaS

**Problem:** An e-commerce SaaS processes both transactional data in MySQL and event logs through S3. They need to integrate third-party data, transform it, and serve it to analytics teams.

**Solution:** They built a lightweight data lake architecture:
- **Ingestion:** Stitch for third-party data, custom Dagster assets for MySQL and S3
- **Orchestration:** Dagster for unified scheduling and observability
- **Transformation:** dbt for analytics transformations
- **Storage:** Snowflake for final data warehouse
- **Observability:** Built-in Dagster observability plus custom metrics

**Impact:**
- Reduced time to add new data sources from weeks to days
- Standardized error handling and alerting across all pipelines
- Enabled self-service analytics for business teams

**Lesson:** Start simple. A lightweight stack with good orchestration beats a complex stack with poor coordination.

### Case Study 2: GCP-Native Stack for Growing Startup

**Problem:** A startup needs a simple, cost-effective data platform that leverages their existing GCP infrastructure.

**Solution:** They built a GCP-native stack:
- **Storage:** Postgres on Cloud SQL for app data, BigQuery for analytics
- **Replication:** DataStream for CDC from Postgres to BigQuery
- **Orchestration:** Cloud Composer (managed Airflow) for scheduling
- **Transformation:** dbt for BigQuery transformations
- **Visualization:** Looker for dashboards

**Impact:**
- Leveraged native GCP integrations for simplicity
- Reduced operational overhead with managed services
- Enabled quick iterations as requirements evolved

**Lesson:** Match your platform to your cloud provider's strengths. Native integrations reduce complexity.

### Case Study 3: High-Volume Lakehouse for Streaming Company

**Problem:** A streaming company processes billions of events daily and needs both batch and real-time processing.

**Solution:** They built a high-volume lakehouse:
- **Storage:** S3 for raw and processed data (bronze, silver, gold layers)
- **Catalog:** Glue as data catalog
- **Processing:** Spark on EMR for transformations
- **Querying:** Athena for ad-hoc queries
- **Visualization:** Looker for dashboards
- **Real-time:** Event notifications trigger real-time computations

**Impact:**
- Handled billions of events daily with cost-effective storage
- Enabled both batch and real-time processing patterns
- Maintained data quality through medallion architecture

**Lesson:** For high-volume use cases, separate storage from compute. Use the right tool for each job.

---

## Decision Framework: Choosing Your Architecture

### When to Use ETL

Choose ETL when:
- You need to reduce warehouse compute costs
- Final data shape is well-defined and stable
- You don't need raw data for retrospective analysis
- Transformations are complex and benefit from preprocessing

**Trade-offs:** Less flexibility, raw data discarded, harder to adapt to new requirements.

### When to Use ELT

Choose ELT when:
- You want to preserve raw data for flexibility
- Different teams need different transformations
- Cloud warehouse compute is affordable
- You want to enable self-service analytics

**Trade-offs:** Higher storage costs, requires warehouse compute capacity, raw data management overhead.

### When to Use Lakehouse

Choose lakehouse when:
- You process very large volumes of data
- You need both batch and streaming processing
- Cost-effective storage is a priority
- You want to separate storage from compute

**Trade-offs:** More complex architecture, requires metadata management, less SQL-friendly than warehouses.

### Hybrid Approaches

Most production platforms combine patterns:
- **ETL for well-defined pipelines:** Financial reporting, regulatory compliance
- **ELT for exploratory analytics:** Data science, ad-hoc analysis
- **Lakehouse for high-volume sources:** Event streams, IoT data

The key is consistency: use the same orchestration, observability, and quality patterns across all approaches.

---

## Best Practices and Common Pitfalls

### Start with Orchestration

The orchestrator is the foundation of your platform. Choose it first, then build around it.

**Why it matters:**
- Provides unified control plane
- Enables consistent patterns across pipelines
- Surfaces observability and lineage
- Simplifies operations and debugging

**Common pitfall:** Adding orchestration as an afterthought. This leads to inconsistent patterns and operational complexity.

### Design for Composability

Build your platform with interchangeable components. This enables you to swap tools as requirements change.

**How to implement:**
- Use abstraction layers (resources in Dagster)
- Standardize interfaces between components
- Externalize configuration
- Avoid tight coupling between tools

**Common pitfall:** Tightly coupling tools together. This makes it hard to swap components when needs change.

### Implement Observability Early

You can't fix what you can't see. Implement logging, metrics, and alerting from day one.

**What to monitor:**
- Pipeline execution status and duration
- Data quality metrics
- Resource utilization
- Error rates and failure modes

**Common pitfall:** Adding observability later. It's much harder to retrofit than to build in from the start.

### Plan for Data Quality

Data quality isn't optional. Build it into your platform from the beginning.

**How to implement:**
- Validate data at ingestion
- Test transformations
- Monitor data quality metrics
- Alert on quality issues

**Common pitfall:** Treating data quality as an afterthought. Poor quality data breaks trust and wastes time.

---

## Closing: Building Platforms That Scale

Data platform architecture isn't about choosing the perfect stack—it's about building something that scales with your business, not against it. The best platforms are composable, observable, and designed for change.

Start with orchestration. Add capabilities as you need them. Standardize patterns. Build for composability. Most importantly, build something your team actually wants to use.

**Three things to do this week:**

1. **Audit your current platform:** Map existing tools and patterns. Identify fragmentation and technical debt.

2. **Choose your orchestrator:** If you don't have one, pick one (Dagster, Airflow, Prefect). If you have one, ensure it's the control plane for everything.

3. **Standardize one pattern:** Pick one common use case (e.g., daily batch ingestion) and standardize it. Use it as a template for future pipelines.

Your data platform is the foundation for everything else. Get the architecture right, and everything downstream becomes easier. Get it wrong, and you'll be fighting technical debt forever.

Start simple. Build incrementally. Standardize as you go. Your future self will thank you.

---

## Appendix: Resources

### Code Snippets

See `blog-code-snippets/data-platform-architecture-guide/` for a complete, runnable Dagster project demonstrating all architecture patterns.

**Project Structure:**
- `defs.py`: Main Definitions export (run with `dagster dev -f defs.py`)
- `assets/etl_pipeline.py`: Traditional ETL pattern
- `assets/elt_pipeline.py`: Modern ELT pattern
- `assets/lakehouse_pipeline.py`: Lakehouse/Medallion architecture
- `assets/composable_resources.py`: Composable resources pattern
- `resources/mock_storage.py`: Shared mock storage implementations

**Running the Project:**
```bash
cd blog-code-snippets/data-platform-architecture-guide
uv pip install -e .
dagster dev -f defs.py
```

This starts the Dagster UI where you can explore all architecture patterns, materialize assets, and see how different patterns compare.

### Additional Reading

- [Dagster Documentation: Software-Defined Assets](https://docs.dagster.io/concepts/assets)
- [dbt Documentation: Transformations](https://docs.getdbt.com/docs/introduction)
- [Data Lakehouse Architecture](https://delta.io/)

### Tools Mentioned

- **Dagster**: Orchestration platform for data pipelines
- **dbt**: Transformation layer for analytics
- **Snowflake**: Cloud data warehouse
- **BigQuery**: Google Cloud data warehouse
- **S3**: AWS object storage
- **Spark**: Distributed processing engine

