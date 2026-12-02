# Olist E-Commerce End-to-End Azure Data Engineering Pipeline

An end-to-end cloud data engineering pipeline built on **Microsoft Azure** that ingests, transforms, enriches, and serves **1.5M+ records** across **9 interconnected Olist Brazilian E-Commerce datasets** (99,441 orders, 96,096 customers, and 3,095 sellers) using a **3-tier Medallion Architecture (Bronze, Silver, Gold)**.

---

## Dataset
* **Source:** [Brazilian E-Commerce Public Dataset by Olist (Kaggle)](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
* **Scale & Entities:** ~1.5M+ total records across 9 relational and lookup tables (`orders`, `order_items`, `order_payments`, `order_reviews`, `customers`, `sellers`, `products`, `geolocation`, and `product_category_name_translation`).

---

## Architecture Overview

![End-to-End Azure Data Engineering Architecture](docs/01_architecture_diagram.jpg)

### End-to-End Data Flow
1. **Data Sources:** 7 raw e-commerce CSV datasets + `ForEachInput.json` hosted on **GitHub (HTTP)** alongside relational payment records stored in a **MySQL Database** (`OlistDB_fieldpaygo` on Filess.io) and category translations stored in a **MongoDB NoSQL Database** (`OlistNoSQLDB_givinghigh` on Filess.io).
2. **Data Ingestion (Azure Data Factory):** A metadata-driven ADF pipeline (`LookupforEachInput` → `ForEach1` → `CopyInsideForEach`) dynamically ingests all 7 HTTP CSV datasets alongside a sequential MySQL extraction (`DataFromSQL`) into the **ADLS Gen2 Raw Data (`Bronze/`)** layer.
3. **Data Transformation & Enrichment (Azure Databricks):** PySpark ETL notebooks read raw files from `Bronze/`, standardize timestamps, compute delivery lead times (`actual_delivery_time`, `estimated_delivery_time`, `delay_time`), join relational order and product tables with **MongoDB** category translations via `pymongo`, and write curated **Transformed Data (`Silver/`)** back to ADLS Gen2 in columnar **Parquet** format.
4. **Data Warehousing & Serving (Azure Synapse Analytics):** Serverless SQL pools query the `Silver/` Parquet files via `OPENROWSET` views (`gold.final`) and materialize an analytics-ready **`Gold/`** serving table (`gold.finaltable`) using `CETAS` with Snappy compression and Managed Identity authentication.
5. **Visualization & BI:** The curated Gold serving layer connects seamlessly to downstream reporting tools including **Power BI**, **Tableau**, or **Microsoft Fabric**.

---

## Tech Stack
* **Orchestration & Ingestion:** Azure Data Factory (`olist-ecom-data-fac`)
* **Cloud Storage:** Azure Data Lake Storage Gen2 (`olistecomdatastorageac` / `olistdata` container)
* **Big Data Processing:** Azure Databricks (`olist_spark_workspace`, PySpark, `pymongo`)
* **Data Warehousing & Serving:** Azure Synapse Analytics (`olistemcom-synapse-workspace`, Serverless SQL Pool)
* **External Operational Sources:** MySQL & MongoDB hosted on Filess.io, Raw CSVs on GitHub
* **Security & Governance:** Unity Catalog External Locations, Azure Databricks Access Connector (`olist_access_connector_to_db`), Managed Identity Authentication

---

## Pipeline Breakdown

### 1. Source Database Seeding (`scripts/`)
* Populated a relational **MySQL** database (`OlistDB_fieldpaygo` on Filess.io) with 103,886 payment records (`olist_order_payments`) using batched inserts.
* Populated a **MongoDB** NoSQL collection (`product_categories` in `OlistNoSQLDB_givinghigh`) with 73 Portuguese-to-English product category translations.

### 2. Metadata-Driven Ingestion (`adf/`)
* Engineered a reusable, metadata-driven ingestion pipeline (`data ingestion pipeline`) in **Azure Data Factory** (exported in `adf/ARMTemplateForFactory.json`):
  * **Lookup Activity (`LookupforEachInput`):** Reads `ForEachInput.json` from GitHub containing relative URLs and target filenames for 7 core datasets (`customers`, `geolocation`, `order_items`, `order_reviews`, `orders`, `products`, `sellers`).
  * **Dynamic ForEach + Copy Activity (`ForEach1`):** Iterates through all 7 metadata objects using a single parameterized HTTP source dataset (`DataFromGitHubViaLinkService`) and ADLS Gen2 sink dataset (`CSVFromLinkedServicetoSink`)—eliminating 7 hardcoded copy activities.
  * **Relational SQL Ingestion (`DataFromSQL`):** Sequentially extracts `olist_order_payments` from MySQL (`MySqlTable1`) into the ADLS Gen2 **`Bronze/`** folder (`SQLtoADLS`).

![ADF Pipeline Run Succeeded](docs/adf_pipeline_success.png)

### 3. Big Data Transformation & NoSQL Enrichment (`databricks/`)
* Configured **Unity Catalog Storage Credentials & External Locations** (`adls_connector`) backed by an Azure Managed Identity (`olist_access_connector_to_db`) for credential-free access to ADLS Gen2 on Serverless compute.
* Built PySpark ETL transformations in **Azure Databricks** to standardize timestamps, deduplicate records, calculate delivery lead times and delays, and join relational order/product tables with **MongoDB** category translations via `pymongo`.
* Wrote curated, analytics-ready datasets into the **`Silver/`** layer in columnar **Parquet** format.

### 4. Serverless Warehousing & Gold Serving (`synapse/`)
* Queried `Silver/` Parquet files directly in **Azure Synapse Analytics Serverless SQL** using `OPENROWSET` and created business views (`gold.final` and `gold.final2`) filtering for `delivered` orders.
* Materialized the final serving table (`gold.finaltable`) using **CETAS (Create External Table As Select)** with **Snappy Parquet compression** and **Managed Identity** authentication into the **`Gold/`** container for downstream BI reporting.

---

## Azure Infrastructure (`Ecommerce_live` Resource Group)

![Azure Resource Group](docs/02_azure_resource_group.png)

* **Storage Accounts:** `olistecomdatastorageac` (Medallion Lakehouse: `Bronze/`, `Silver/`, `Gold/`), `synapsestorageacc`
* **Data Factory:** `olist-ecom-data-fac`
* **Databricks Workspace:** `olist_spark_workspace` + `olist_access_connector_to_db`
* **Synapse Workspace:** `olistemcom-synapse-workspace`

---

## Repository Structure

```text
Brazilian-Ecommerce-Azure-Project/
├── adf/
│   ├── ARMTemplateForFactory.json             # Complete ADF pipeline, dataset & linked service definitions
│   └── ARMTemplateParametersForFactory.json   # Sanitized deployment parameters
├── databricks/
│   └── 02_silver_transformations.py           # PySpark ETL & MongoDB enrichment notebook
├── scripts/
│   └── 01_seed_mysql_and_mongodb.ipynb        # MySQL & MongoDB source-seeding notebook
├── synapse/
│   ├── 01_explore_silver.sql                  # OPENROWSET Silver layer queries
│   ├── 02_create_gold_views.sql               # gold.final & gold.final2 views (delivered orders)
│   └── 03_create_gold_cetas_table.sql         # Snappy Parquet CETAS table (gold.finaltable)
├── data/
│   └── raw/                                   # Raw CSV datasets
├── docs/
│   ├── architecture_diagram.png               # End-to-end project flow diagram
│   ├── azure_resource_group.png               # Ecommerce_live Azure resource group overview
│   └── adf_pipeline_success.png               # ADF Succeeded pipeline run screenshot
├── ForEachInput.json                          # Metadata array driving the ADF ForEach loop
└── README.md
```
