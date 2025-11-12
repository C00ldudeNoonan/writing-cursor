# Data platform architecture: A guide

## Understanding data platforms

At its core, a data platform is the technical and architectural foundation that ingests, processes, stores, and serves data for an organization. Early on, organizations may operate a few manual scripts or basic automation tasks to handle data movement. As they mature, the number of tools, pipelines, users, and requirements increases, spurring the need for a centralized platform. This standardization offers greater consistency, easier maintenance, and clearer ownership, all of which become vital as the company's data needs expand.

While many businesses share similar requirements, the platforms they build often vary significantly, influenced by budget, existing infrastructure, and their preference for open source or proprietary software. Despite these differences, there are common principles and patterns that successful data platforms tend to follow.

## Centralization, control, and developer experience

Modern data stacks often involve a constellation of highly specialized tools rather than a single monolithic system. While this unbundling provides flexibility, it can also lead to fragmentation, inconsistent standards, and greater maintenance burdens. Centralizing control—ideally via a unified control plane—addresses these issues by orchestrating workflows, cataloging assets, managing data quality, and surfacing observability tooling, all from a single interface.

For example, consider a fintech startup that automates data ingestion from multiple banking partners. Without a unified platform, different data engineers might push scripts to various locations, monitor jobs through unique dashboards, or apply different standards for data quality. This results in fragmented visibility and frequent operational pain points. By adopting a centralized control plane—through an orchestrator like [Dagster](https://dagster.io/) or [Airflow](https://airflow.apache.org/)—they can standardize scheduling, error handling, alerting, and lineage tracking, reducing risk and supporting compliance requirements.

Developer experience improves in centralized platforms through standardized practices, reusable workflows, code encapsulation, and shared observability. This approach increases team velocity, enhances data trust, and reduces duplicated effort.

## Platform architecture and scalability

A robust data platform architecture scales alongside the business and adapts to evolving requirements. Early choices in platform design shape the platform's flexibility, risk of vendor lock-in, and maintenance complexity over time.

Consider a rapidly growing SaaS company. In their early days, a small set of Python scripts might move CSV exports from cloud storage into a database nightly. As the business scales—to accommodate more datasets, tighter SLAs, and higher volumes—this ad-hoc arrangement proves unsustainable. By introducing composability and extensibility, the platform can absorb new tools, modify workflows, or migrate data storage services with minimal friction. For instance, swapping out an ingestion tool or adding streaming analytics can be done through abstraction layers rather than wholesale rewrites.

### Composability and extensibility

A composable data platform is built around loosely coupled, interchangeable components instead of rigid, tightly integrated solutions. This philosophy, borrowed from object-oriented design, means that new tools or subsystems (like a different transformation engine or BI tool) can be integrated without disrupting existing flows.

As an example, a media analytics firm initially uses [BigQuery](https://cloud.google.com/bigquery) as their warehouse and Cloud Composer for orchestration. Later, increased costs prompt them to transition storage to [S3](https://aws.amazon.com/s3/) files and use [Spark](https://spark.apache.org/) for large-scale processing. Because their ingestion, orchestration, and cataloging functions are separated by abstraction, this transition only involves adjusting configuration and plugin modules, rather than rebuilding end-to-end pipelines.

### Key platform capabilities

A mature data platform typically includes the following core capabilities:

* Orchestration: Automating and tracking pipelines and workflows.  
* Ingestion: Bringing in data from various source types.  
* Data Cataloging: Recording data lineage, schema, and business meaning.  
* Transformation: Processing and preparing data for consumption.  
* Storage: Durable, scalable repositories for raw and processed data.  
* Replication: Copying data reliably across systems.  
* Observability: Monitoring the health, freshness, and reliability of data and pipelines.  
* Data Versioning: Managing changes and history within datasets.

Organizations may use a combination of open-source tools, cloud-native solutions, and vendor platforms to fulfill these needs. For example, a retail startup might use [Fivetran](https://fivetran.com/) for ingestion, [dbt](https://www.getdbt.com/) for transformations, [Snowflake](https://www.snowflake.com/) for storage, and [Monte Carlo](https://www.montecarlodata.com/) or [Datafold](https://www.datafold.com/) for observability, all coordinated through [Dagster](https://dagster.io/) or [Prefect](https://www.prefect.io/).

Supporting features such as logging, retries, backfilling, and self-healing pipelines are essential for resilience and reliability. Their presence distinguishes a robust platform from a loose patchwork of scripts.

## Common architectural patterns

Data platform architectures typically follow one of several proven patterns, each with distinct advantages and trade-offs:

### Traditional ETL (Extract-Transform-Load)

Data is pulled from source, transformed en route, and then written to the target system in its final, consumer-ready form. This approach is straightforward and reduces warehouse compute costs since only final results are stored. For example, a consumer goods retailer may extract daily sales from a point-of-sale system, aggregate by region in the transformation step, and load summary tables to [Redshift](https://aws.amazon.com/redshift/) for reporting.

Limitation: ETL can reduce future flexibility—raw data is discarded, constraining retrospective analyses.

### Modern ELT (Extract-Load-Transform)

In this now-dominant approach, data is ingested and loaded in its raw form first, with transformations occurring in the target system. Cloud warehouses and massively parallel engines have enabled this by making in-warehouse processing affordable at scale. For a travel booking aggregator, this enables storing raw clickstream logs in [BigQuery](https://cloud.google.com/bigquery), with different teams later transforming that data to answer distinct business questions—enabling data science and analytics teams to work independently on the freshest, unaltered dataset.

### Data lakehouse

Blending data lakes' scalability with data warehouse structure, the lakehouse architecture uses cloud object storage (e.g., [S3](https://aws.amazon.com/s3/), GCS) for raw and processed data, often pairing files in columnar formats (Parquet, [Delta Lake](https://delta.io/)) with metadata layers for ACID guarantees and schema management. A healthcare analytics provider processing terabytes of IoT sensor data might use this architecture: events land as raw files (bronze), are cleaned and validated into standardized tables (silver), and then aggregated for dashboard consumption (gold).

### Event-driven architecture

Architectures based on real-time streaming use event triggers (such as [Kafka](https://kafka.apache.org/) topics or S3 event notifications) to initiate data processing immediately upon data arrival. This method is ideal for use cases like real-time fraud detection in financial transactions. However, it introduces complexity, requiring careful state management, specialized streaming tools, and robust observability to ensure reliable and accurate processing.

Often, organizations combine these patterns—batch ingestion for history, streaming for fresh transactions, and ELT for flexible transformations.

Yes, ETL is a fundamental part of data architecture. It represents one of the common architectural patterns for data pipelines, though modern platforms often utilize ELT as an alternative where raw data is preserved and transformations occur within the target system, providing greater flexibility for evolving business needs.

## Data pipeline patterns

Three common pipeline patterns emerge across architectures:

* Push: Source systems deliver data into the platform (e.g., webhooks writing to [S3](https://aws.amazon.com/s3/)).  
* Pull: The platform fetches data from source systems at scheduled intervals (e.g., job querying an API each night).  
* Poll: The platform repeatedly checks for the presence of new data or message events (e.g., polling a message queue).

These patterns determine ownership, cadence, and reliability concerns. For example, in a media monitoring firm, webhooks (push) deliver breaking news events as soon as they occur, while nightly jobs (pull) update slower-changing reference data.

A principle underlying robust pipeline design is idempotency. Pipelines should be designed so that re-running them with the same inputs yields the same result, minimizing errors from retries or duplicate events. For instance, a sales reporting pipeline processes data for the defined window "April 1-2, 2024." If re-triggered, it processes the same window, ensuring metrics remain consistent.

## Data modeling: medallion architecture

Adopting clear data modeling patterns is critical for reliability, clarity, and governance. The Medallion Architecture, widely used in lakehouses and warehouses, compartmentalizes data into three distinct stages that represent the primary types of data architecture:

* Bronze: Raw, ingested data—often semi-structured or schemaless.  
* Silver: Cleaned and validated data, with standardized schema, ready for internal consumption.  
* Gold: Curated, aggregated datasets designed for business consumption, dashboards, or applications.

To illustrate, consider a logistics company: Vehicle telemetry streams arrive in raw JSON (bronze), are cleansed to remove malformed records and standardized (silver), and then summarized to show daily delivery success rates by region (gold).

Separating reads and writes—clean data in one layer, consumption from another—not only aids auditability and recovery but also enables smooth adaptation to ever-evolving source data and business requirements.

## Data quality: dimensions and enforcement

Consistent, high-quality data is essential for trust and business outcomes. Industry-recognized dimensions of data quality include:

* Timeliness: Is the data current? (E.g., weekly financial reports must land on time.)  
* Completeness: Are all required fields present? (E.g., no customer record is missing an email.)  
* Accuracy: Do values reflect reality? (E.g., order amounts match transaction receipts.)  
* Validity: Are values within expected formats or categories? (E.g., dates are valid and product types are allowed.)  
* Uniqueness: Are entities like IDs not duplicated? (E.g., two SKUs with the same code signal an inventory problem.)  
* Consistency: Do values agree across sources/systems? (E.g., a customer's status matches in CRM and billing.)

A robust data platform enforces quality at all stages—at ingestion, post-replication, during transformation, and at reporting. Data quality frameworks (like [Great Expectations](https://greatexpectations.io/), Deequ, dbt tests, or [Soda](https://www.soda.io/)) can apply checks, track data test history, and block downstream updates if issues arise.

By integrating data quality enforcement with the platform's orchestrator, organizations can automatically alert responsible teams, stop bad data from propagating, and ensure both technical and non-technical stakeholders maintain trust in enterprise data.

## Real-world example architectures

Example 1: Lightweight data lake for an e-commerce SaaS

An e-commerce SaaS processes both transactional data in MySQL and event logs through [S3](https://aws.amazon.com/s3/). [Stitch](https://www.stitchdata.com/) ingests third-party data, [Dagster](https://dagster.io/) orchestrates pipelines, and transformations happen via [dbt](https://www.getdbt.com/) before data lands in [Snowflake](https://www.snowflake.com/) for reporting. For certain sensitive information, only aggregate data is processed, reducing risk and resource consumption.

Example 2: GCP-native stack for a growing startup

A startup leverages Postgres on Cloud SQL for their app's data, replicates into [BigQuery](https://cloud.google.com/bigquery) using DataStream, orchestrates ETL jobs with Cloud Composer (managed [Airflow](https://airflow.apache.org/)), and visualizes metrics in [Looker](https://looker.com/). This stack is simple and takes advantage of native integrations, supporting quick iterations.

Example 3: High-volume lakehouse for a streaming company

A streaming company with billions of events daily uses [S3](https://aws.amazon.com/s3/) for raw and processed data, Glue as a data catalog, [Spark](https://spark.apache.org/) on EMR for transformations, Athena for queries, and [Looker](https://looker.com/) for dashboards. Real-time computations are triggered by event notifications, enabling low-latency insights without overloading any single system.

## Conclusion

There is no single template for building a data platform, but common patterns and proven principles provide critical guidance:

* Design for centralization of control and visibility.  
* Keep the platform composable and extensible to support growth and change.  
* Apply robust data modeling strategies for clarity and flexibility.  
* Enforce quality and observability at all points in the data lifecycle.  
* Select and integrate tools based on clear architectural patterns, not transient trends.

A successful data platform is more than the sum of its tools—it is the foundation for reliable, scalable analytics and operational excellence.

With this guide, teams at any stage can make informed decisions as they architect a data platform that grows with their business, providing not just technical capability but robust, trusted business value.

