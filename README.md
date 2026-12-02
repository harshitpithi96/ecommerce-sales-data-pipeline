# E-Commerce Sales Data Processing Pipeline

## 1. Project Overview

This project implements an end-to-end data processing and analytics pipeline for e-commerce sales data using Databricks, PySpark, Delta Lake and SQL.

The objective is to ingest raw customer, product and order datasets, perform data cleansing and enrichment, create aggregated datasets, and generate business reports for profitability analysis.

The solution follows a Medallion Architecture with Bronze, Silver and Gold layers, supported by reusable transformation modules, Test-Driven Development (TDD), data quality validations and automated workflow orchestration.

## 2. Development Environment

The complete implementation, testing and pipeline execution were performed using Databricks Free Edition.

| Component | Technology |
|---|---|
| Development platform | Databricks Free Edition |
| Databricks workspace user | Kaavish Kumar |
| Data processing | Apache Spark / PySpark |
| Storage format | Delta Lake |
| Data governance | Unity Catalog |
| Reporting | Spark SQL |
| Testing framework | Pytest |
| Orchestration | Databricks Jobs |
| Compute | Serverless |
| Version control | GitHub |

All data processing and testing were performed within the Databricks environment without requiring a local Spark installation.

## 3. Assignment Requirements and Implementation

The following table maps each assignment requirement to its corresponding implementation notebook.

| Requirement | Implementation | Notebook |
|---|---|---|
| Task 1 | Create raw tables for each source dataset | [01_raw_ingestion](notebooks/01_raw_ingestion.ipynb) |
| Task 2 | Create enriched Customer and Product tables | [02_enrichment](notebooks/02_enrichment.ipynb) |
| Task 3 | Create enriched Orders table with customer information, product classifications and rounded profit | [02_enrichment](notebooks/02_enrichment.ipynb) |
| Task 4 | Aggregate profit by year, product category, product subcategory and customer | [03_aggregation](notebooks/03_aggregation.ipynb) |
| Task 5 | Generate all four requested SQL reports | [04_sql_reporting](notebooks/04_sql_reporting.ipynb) |

Supporting notebooks:

- [Data Exploration](notebooks/00_data_exploration.ipynb): Source data profiling, anomaly investigation and data quality findings.
- [Test Execution](tests/run_tests.ipynb): Execution of the automated test suite.

## 4. Source Datasets

Three source datasets were provided in different file formats.

| Dataset | File format | Record count |
|---|---|---:|
| Customer | Excel | 793 |
| Products | CSV | 1,851 |
| Orders | JSON | 9,994 |

Source files are uploaded to a Unity Catalog managed volume:

`/Volumes/ecommerce/landing/raw_files`

The original source data is preserved in the Bronze layer before any business transformations are applied.

## 5. Data Pipeline Architecture

The pipeline follows the Medallion Architecture to separate raw ingestion, data cleansing, enrichment and business-level aggregation.

**Source Files → Landing Volume → Bronze → Silver → Gold → SQL Reporting**

### Landing Layer

Stores the original Excel, CSV and JSON source files in a Unity Catalog managed volume.

### Bronze Layer — Raw Ingestion

Responsible for reading source files and persisting them as Delta tables.

Key responsibilities:

- Read Excel, CSV and multiline JSON source files.
- Handle quoted values and escaped characters in CSV files.
- Standardize column names.
- Validate the presence of required columns.
- Preserve source records without applying business transformations.

Output tables:

| Table | Records |
|---|---:|
| ecommerce.bronze.customers | 793 |
| ecommerce.bronze.products | 1,851 |
| ecommerce.bronze.orders | 9,994 |

### Silver Layer — Data Cleansing and Enrichment

Responsible for improving data quality, standardizing data types and enriching order records.

**Customer transformations**

- Remove unsupported characters from customer names while preserving Unicode letters, apostrophes and hyphens.
- Normalize unnecessary whitespace.
- Standardize structurally valid phone numbers to a ten-digit format.
- Replace invalid phone numbers with null values.
- Restore leading zeros in four-digit postal codes.
- Preserve missing customer names without generating artificial values.

**Product transformations**

- Convert product prices to numeric data types.
- Preserve all source product records.
- Create a distinct product classification lookup for Orders enrichment.
- Validate product classification uniqueness before joining.

**Order transformations and enrichment**

- Convert order and shipping dates to date data types.
- Round profit to two decimal places.
- Enrich orders with customer name and country.
- Enrich orders with product category and subcategory.
- Use prefix-based classification as a fallback for missing product references.
- Validate that enrichment does not increase or decrease the original order record count.

Output tables:

| Table | Records |
|---|---:|
| ecommerce.silver.customers | 793 |
| ecommerce.silver.products | 1,851 |
| ecommerce.silver.orders | 9,994 |

### Gold Layer — Profit Aggregation

The Gold layer provides a reusable aggregated dataset for business reporting.

Profit is aggregated at the following grain:

- Order year
- Product category
- Product subcategory
- Customer ID and customer name

Customer ID is retained as the customer identifier to prevent customers with identical or missing names from being incorrectly combined.

The aggregated profit is rounded to two decimal places.

Output table:

| Table | Records |
|---|---:|
| ecommerce.gold.profit_aggregation | 8,092 |

Profit reconciliation is performed between the Silver Orders table and Gold aggregation table to ensure that aggregation does not result in profit discrepancies.

### Reporting Layer

The reporting notebook generates the four requested business reports using the Gold aggregation table.

| Report | Output records |
|---|---:|
| Profit by year | 4 |
| Profit by year and product category | 12 |
| Profit by customer | 793 |
| Profit by customer and year | 2,499 |

All reports are generated using SQL without requiring repeated joins to the underlying Customer and Product datasets.

## 6. Key Design Decisions

| Decision | Rationale |
|---|---|
| Medallion Architecture | Separates ingestion, cleansing, enrichment and aggregation responsibilities. |
| Delta Lake tables | Provides transactional storage, schema management and table history. |
| PySpark for transformations | Enables distributed processing, reusable transformation functions and independent unit testing. |
| SQL for reporting | Provides a straightforward interface for business-level analytical queries. |
| Full-refresh processing | Appropriate for the supplied static source files and simplifies reproducible execution. |
| Left joins for enrichment | Preserves order records even when matching dimension records are unavailable. |
| Distinct product classification lookup | Prevents duplicate product records from multiplying order records and inflating profit. |
| Exact product matching with prefix fallback | Prioritizes authoritative product records while recovering classifications where possible. |
| Dynamic prefix mapping | Avoids hardcoded business mappings and derives classifications from the available product master. |
| Separate Customer and Product tables | Preserves the independent source entities and avoids an unnecessary customer-product Cartesian join. |
| Customer ID in aggregation | Prevents incorrect grouping of customers with identical or missing names. |
| Reusable Gold aggregation | Supports all four reporting requirements through a single aggregated dataset. |
| Serverless compute | Avoids manual cluster provisioning and simplifies execution within Databricks Free Edition. |

## 7. Testing Strategy

The implementation follows a Test-Driven Development approach using Pytest.

The RED-GREEN development cycle was used for transformation and aggregation logic:

- RED: Define expected behaviour through test cases.
- GREEN: Implement the functionality required to satisfy the tests.
- Refactor: Simplify and improve implementation while preserving expected behaviour.

Tests are maintained separately from the processing notebooks.

| Test module | Coverage |
|---|---|
| tests/test_utils.py | Shared utility functions |
| tests/test_transformations.py | Order, product and customer transformations, product fallback enrichment |
| tests/test_aggregations.py | Profit aggregation, aggregation grain, negative profit, missing names and reconciliation |

The test suite covers scenarios including:

- Date conversion.
- Positive, negative and zero profit.
- Profit rounding.
- Product price conversion.
- Customer name cleansing.
- Invalid and missing phone numbers.
- Postal code normalization.
- Exact product matching.
- Prefix-based fallback enrichment.
- Unmatched product references.
- Duplicate product handling.
- Order record preservation.
- Profit reconciliation.

The automated test suite can be executed using [run_tests.ipynb](tests/run_tests.ipynb).

## 8. Data Quality and Error Handling

Data quality validations are incorporated into different pipeline stages.

| Validation | Purpose |
|---|---|
| Required column validation | Detect missing source columns before processing. |
| Standardized column uniqueness | Prevent duplicate column names after normalization. |
| Customer lookup uniqueness | Prevent duplicate customer records from multiplying orders. |
| Product classification uniqueness | Detect conflicting classifications for the same product ID. |
| Product prefix uniqueness | Prevent ambiguous fallback classification. |
| Order count reconciliation | Ensure enrichment preserves all original order records. |
| Profit reconciliation | Ensure aggregation preserves the total profit calculated from enriched orders. |

Critical validation failures raise explicit exceptions to prevent incorrect downstream processing.

Non-critical source data issues, such as unavailable customer names and invalid phone numbers, are handled without unnecessarily discarding business records.

## 9. Databricks Workflow Orchestration

The processing pipeline is orchestrated using a native Databricks Job.

Job name: `ecommerce_sales_data_pipeline`

The workflow consists of four sequential notebook tasks.

| Task | Notebook | Dependency |
|---|---|---|
| raw_ingestion | 01_raw_ingestion | None |
| data_enrichment | 02_enrichment | raw_ingestion |
| profit_aggregation | 03_aggregation | data_enrichment |
| sql_reporting | 04_sql_reporting | profit_aggregation |

Each downstream task executes only after its upstream dependency completes successfully.

The workflow uses serverless compute and is configured for manual execution because the source datasets are static.

Data exploration and unit testing notebooks are maintained independently from the scheduled processing workflow.

### Pipeline Execution

![Databricks Pipeline Execution](docs/images/successful_pipeline_run.png)

## 10. Final Results

The final implementation produces seven Delta tables across the Bronze, Silver and Gold layers.

| Layer | Table | Records |
|---|---|---:|
| Bronze | customers | 793 |
| Bronze | products | 1,851 |
| Bronze | orders | 9,994 |
| Silver | customers | 793 |
| Silver | products | 1,851 |
| Silver | orders | 9,994 |
| Gold | profit_aggregation | 8,092 |

The final reports preserve the overall profit across different aggregation levels.

## 11. Performance and Scalability

Although the supplied datasets are relatively small, the solution uses distributed PySpark DataFrame operations for data processing.

Key considerations:

- Select only required dimension columns during enrichment.
- Remove duplicate classification records before joining.
- Use built-in Spark transformations instead of Python UDFs.
- Persist reusable intermediate datasets as Delta tables.
- Perform business reporting against the Gold aggregation rather than repeatedly processing raw orders.
- Avoid unnecessary partitioning and optimization operations for the current data volume.



