# Enforcing data quality: A guide

## Understanding data quality

Data quality refers to the ability of data to serve its intended purpose in a given context. Ensuring quality is not a single step or technology, but a framework that permeates the entire data lifecycle. Data quality is typically defined according to several core dimensions: timeliness, completeness, accuracy, validity, uniqueness, and consistency. These dimensions provide the foundation for data quality standards and inform how enforcement mechanisms are designed across the platform.

For example, a retail company may rely on inventory data to forecast demand and manage logistics. If products are missing from the system (completeness), quantities are incorrect (accuracy), or timestamps are out of date (timeliness), business decisions may become flawed, leading to overstock or missed sales.

### The six dimensions of data quality

Timeliness refers to how current and updated the data is. For instance, a financial institution expecting daily transaction reports may face regulatory risk if yesterday's data does not arrive on schedule.

Completeness ensures that required data fields are present. In a customer table, if the 'email' column is expected to always be populated but half the entries are blank, marketing campaigns may fail to reach their targets.

Accuracy concerns whether data represents reality. Consider a shipping company recording package weights; if the data indicates a negative weight or an impossible route, downstream cost calculations will be incorrect.

Validity ensures that data follows defined rules or formats. For a bank, an 'account\_type' field should only contain values like 'checking' or 'savings', not arbitrary entries.

Uniqueness guarantees that data expected to be singular is not duplicated. Duplicate invoice numbers in an accounting system can cause billing errors and customer complaints.

Consistency ensures data does not conflict across sources or over time. If customer addresses differ between the CRM and the Support Ticketing System without cause, fulfillment and service quality may suffer.

### Common dimensions frameworks

While the article outlines six dimensions, data quality is often discussed in terms of different frameworks:

The 5 elements of data quality typically include:

1. Timeliness \- How current and updated the data is  
2. Completeness \- Ensuring all required data fields are present  
3. Accuracy \- Whether data represents reality correctly  
4. Validity \- Enforcing that data follows defined rules or formats  
5. Consistency \- Ensuring data doesn't conflict across sources or over time

The 3 C's of data quality refer to:

1. Completeness \- Ensuring all required data fields are present  
2. Consistency \- Making sure data doesn't conflict across sources or over time  
3. Correctness (or Accuracy) \- Whether data represents reality

Four fundamental elements often cited include:

1. Accuracy \- Whether data represents reality correctly  
2. Completeness \- Ensuring all required data fields are present  
3. Timeliness \- How current and updated the data is  
4. Consistency \- Making sure data doesn't conflict across sources or over time

These frameworks are all part of the broader six-dimensional approach detailed above, which also includes validity and uniqueness as additional important aspects of data quality.

## Common pitfalls and impacts

Low data quality often manifests as operational disruption, increased costs, and loss of trust. For example, an e-commerce business where duplicate SKUs result in orders for out-of-stock products will see customers receive apologies rather than goods, while the operations team spends valuable time correcting errors rather than supporting business growth.

Similarly, failing to enforce data quality can have regulatory and compliance consequences. If a healthcare provider's patient records systems are not kept consistent and complete, audits may reveal gaps that expose the organization to fines or risk to patient safety.

## Approaching data quality: A lifecycle perspective

Enforcing data quality is not restricted to a single "gate" in the data pipeline. Rather, it is an ongoing process that must be embedded at every stage, from the initial creation of data in source systems to its ultimate presentation to end-users and applications.

### 1\. At the application layer

Quality enforcement begins where data originates. For example, a SaaS provider collecting email addresses during user sign-up can enforce basic client-side and server-side validation to ensure only correctly formed email addresses are accepted at the outset.

When this step is skipped, invalid data propagates downstream, where data warehouses may have to either reject, cleanse, or work around bad records. Fixing issues earlier is less expensive and more robust than correcting them late in the process.

### 2\. During data ingestion and replication

As data moves from operational systems into analytical platforms, such as data lakes or warehouses, quality checks should validate that incoming records still meet standards for completeness and validity. Consider a scenario where a scheduled replication from a production database skips records due to a failed transform. If not detected, this leads to incomplete analytic datasets.

A well-designed ingestion pipeline would verify that the number of records imported matches expectations and that unique identifiers remain unique. Where discrepancies are found, alerts can be raised, and the process can be halted before errors compound downstream.

### 3\. In the transformation and modeling layer

Raw data is commonly transformed, aggregated, or joined with additional sources before being made available for analysis. This stage is susceptible to issues such as unintended data loss, misapplied logic, or illegal joins.

Consider a data pipeline that combines a 'users' table with transactional event logs. If either source is missing records (completeness) or key fields are inconsistent (consistency), the resulting model may double-count users or assign transactions to the wrong party.

Transformation logic should therefore include checks for null values, reference integrity, and expected value ranges.

### 4\. At the consumption and reporting stage

Before data is surfaced to business stakeholders or reported externally, additional validations should be carried out. For example, if a sales dashboard receives data from multiple sources, final row counts, derived metrics, and aggregated figures should be compared against known benchmarks.

If a projected sales figure suddenly drops to zero without explanation, prompt detection and investigation can prevent significant business misunderstanding or misreporting.

## Tools, technologies, and control planes

Multiple tools facilitate data quality enforcement, often optimized for integration with specific data processing frameworks. For example, platforms like Great Expectations and Soda provide declarative means to define and monitor data quality rules. Deequ, built for Apache Spark, enables validation at scale on big data.

Despite the diversity of tools, maintaining a unified methodology for quality rule enforcement is essential. This is achieved with a centralized control plane, often embodied in a workflow orchestrator or pipeline manager. The orchestrator serves as the central observer and enforcer of data quality, determining which jobs can proceed, surfacing alerts, and consolidating standards across various team-defined rules.

Consider a large multi-brand retailer with multiple analytics teams using distinct validation frameworks. Consolidating reporting and exception handling at the orchestrator layer ensures that inconsistent or stale data does not reach dashboards, regardless of which team owned the dataset or which tool they used to validate it.

## Centralizing enforcement: The role of the orchestrator

The orchestrator, central in modern data platforms, is instrumental for enforcing data quality in a scalable, standardized way. It is responsible for:

* Initiating data quality checks at critical pipeline stages  
* Acting upon validation failures (e.g., pausing downstream jobs)  
* Recording data lineage and quality outcomes over time  
* Notifying on-call staff or downstream consumers about quality issues  
* Integrating with data catalogs to update the dataset health status

For example, suppose a scheduled ingest of partner data fails a uniqueness check (such as duplicate transaction IDs). The orchestrator can halt the subsequent transformation tasks, log an incident, and notify both the pipeline owner and business stakeholders about the delay, thus preventing the distribution of incorrect reports.

## Example: Enforcing data quality end-to-end

A global logistics company managing package movement demonstrates this data flow:

1. Origin: Drivers use a mobile app to scan packages as they load and unload them from vehicles.  
2. Ingestion: Package scan events are transmitted to an event-streaming system.  
3. Transformation: Data engineering pipelines aggregate daily package routes and join this data with customer delivery promises.  
4. Reporting: Operations dashboards visualize on-time delivery rates and exceptions.

Enforcement occurs at each layer:

* At the mobile app layer, only valid package barcodes can be scanned.  
* During ingestion, events are validated for completeness (all expected fields present), accuracy (timestamp within vehicle's route window), and uniqueness (package scanned only once per stop).  
* In transformation, joins check for consistent route IDs and flag orphaned records.  
* In reporting, metrics are reconciled with external carrier data for further consistency.

A centralized control plane monitors each phase, halting pipeline execution if data fails validation and routing alerts to relevant operational teams. Over time, these checks become more refined as new exceptions surface and user feedback is incorporated.

## Overcoming the challenges

Enforcing data quality is inherently cross-functional: it requires alignment between data engineering, subject matter experts, governance, and operations. There is often a trade-off between strict enforcement (risking false positives and operational friction) and leniency (risking poor data quality reaching end-users).

Strategies to navigate these challenges include:

* Collaboration on rule definition: Quality criteria should be co-developed with data owners and consumers. Only the business can determine if certain missing data can be tolerated for a period.  
* Progressive rollout: Not all checks need to be enforced at once. Begin with critical fields and expand coverage as platform maturity grows.  
* Transparent exception handling: All failed checks should be logged, with clear pathways for remediation, escalation, or override.

## Anticipating change

No data platform is static—neither are its data quality requirements. As business needs evolve, new data sources are integrated, and governance regimes change, enforcing data quality becomes an ongoing process. The platform must therefore support updating, versioning, and expanding validation logic without major disruption.

For example, a fintech company expanding into a new country may need to enforce new validity checks for different address formats. The data platform should support the central inclusion of these checks, with minimal code changes and high traceability.

## Conclusion

Enforcing data quality demands more than selecting the right tools or implementing a single checkpoint. It requires a comprehensive approach: defining clear standards that capture what "fit for purpose" means for your business, embedding validation at every stage of the data lifecycle, centralizing control with effective observability, and coordinating across teams.

A well-orchestrated enforcement framework ensures that poor quality data is caught early, root causes are addressed, and trust in the organization's data assets is maintained. A commitment to data quality enforcement is a commitment to operational excellence, business agility, and sustained data-driven success.

