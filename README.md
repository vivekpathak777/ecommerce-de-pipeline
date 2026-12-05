
# 🛒 EcomKart | End-to-End E-Commerce Data Engineering Pipeline

An end-to-end data engineering project demonstrating incremental data ingestion, data transformation, workflow orchestration, data quality validation, and business intelligence using a modern data stack.

Built using **Databricks, Apache Spark, Delta Lake, dbt Cloud, Apache Airflow, Python, SQL, Power BI, and GitHub**.

---

## 🛠️ Technology Stack

| Technology | Purpose |
|---|---|
| Python | Synthetic data generation |
| Databricks | Data ingestion and transformation |
| PySpark | Data cleaning and processing |
| Unity Catalog | Data governance and storage |
| Delta Lake | Incremental ingestion and schema evolution |
| dbt Cloud | Gold layer transformation and testing |
| Apache Airflow | End-to-end workflow orchestration |
| Power BI | Business intelligence and reporting |
| GitHub | Version control |
| GitHub Codespaces | Airflow execution environment |

---

## 🏗️ Project Architecture

![Project Architecture](architecture.png)

```text
Python Synthetic Data Generator
              |
              v
Databricks Unity Catalog Volume
     Historical + New CSV Batches
              |
              v
       BRONZE LAYER
   Incremental Delta MERGE
              |
              v
       SILVER LAYER
   PySpark Transformations
     Data Quality Checks
              |
              v
        GOLD LAYER
     dbt SQL Models & Tests
              |
              v
      POWER BI DASHBOARD

 Apache Airflow orchestrates
 the Databricks and dbt jobs.
```

---

## 🎯 Business Use Case

EcomKart is a fictional e-commerce platform that generates customer, product, order, and payment data.

The objective is to build a repeatable data pipeline that processes newly arriving business transactions while preserving historical data and delivering analytics-ready datasets.

The project simulates incoming source-system data using Python and Databricks Unity Catalog Volumes.

---

## 📂 Source Data

The initial historical dataset consists of:

| Dataset | Initial Records | Records per New Batch |
|---|---:|---:|
| Customers | 100 | 10 |
| Products | 50 | 5 |
| Orders | 500 | 50 |
| Payments | 500 | 50 |

Each new batch contains unique identifiers and maintains relationships between customers, products, orders, and payments.

---

## 🔄 Incremental Data Generation

The `00_generate_daily_data` notebook simulates the arrival of new business transactions.

Key features:

- Dynamic primary key generation
- Unique timestamp-based batch folders
- Preservation of previously generated CSV files
- Referential integrity between datasets
- Batch completion using a `_SUCCESS` marker
- Batch generation timestamps in Indian Standard Time (IST)

Each new generator execution produces 50 additional orders along with related customer, product, and payment records.

---

## 🥉 Bronze Layer — Incremental Ingestion

Implemented using PySpark and Delta Lake.

- Reads historical and newly generated CSV files
- Preserves raw source data
- Discovers completed incoming batches
- Validates primary keys
- Uses insert-only Delta MERGE
- Preserves historical records
- Prevents duplicate ingestion during batch reprocessing
- Accommodates schema evolution

Reprocessing the same completed batch does not introduce duplicate records, demonstrating idempotent ingestion.

---

## 🥈 Silver Layer — Data Cleaning and Transformation

Implemented using PySpark.

Transformations include:

- Data type conversion
- String cleaning and standardization
- Null-value handling
- Duplicate removal
- Order and payment status validation
- Referential integrity checks
- Processing timestamp generation
- IST batch timestamp conversion

The Silver layer rebuilds clean datasets from the complete Bronze tables.

This project uses a hybrid processing approach: incremental Bronze ingestion and full-refresh Silver transformations.

---

## 🥇 Gold Layer — dbt Cloud

The Gold layer transforms cleaned Silver data into business-ready analytical tables.

### Gold Models

| Model | Description |
|---|---|
| `fct_sales` | Order-level sales, product, payment, revenue, and batch timestamp information |
| `monthly_sales` | Monthly aggregated business performance metrics |

### Data Quality Testing

dbt tests validate data uniqueness, mandatory fields, and other configured data quality rules.

```bash
dbt build --select +monthly_sales
```

### dbt Data Lineage

![dbt Lineage](dbt_lineage.png)

---

## 🌬️ Workflow Orchestration — Apache Airflow

Apache Airflow orchestrates the complete data processing workflow using REST APIs.

### Airflow DAG

`ecommerce_end_to_end_pipeline`

### Execution Flow

```text
Trigger Airflow DAG
        |
        v
run_databricks_etl
        |
        |-- Generate New CSV Batch
        |-- Bronze Incremental Ingestion
        |-- Silver Transformation
        |
        v
run_dbt_gold
        |
        |-- Build Gold Models
        |-- Execute Data Quality Tests
        |
        v
Power BI Manual Refresh
```

The dbt task executes only after the Databricks job completes successfully.

Credentials are managed using Airflow Connections rather than hardcoded in DAG source code.

### Successful Airflow Execution

![Airflow Execution](airflow_success.png)

---

## 📊 Power BI Dashboard

Power BI connects directly to the Databricks Gold layer using Import mode.

The dashboard visualizes:

- Total Revenue
- Total Orders
- Completed Orders
- Order Completion Rate
- Average Order Value
- Monthly Revenue Trends
- Revenue by Product Category
- Top 5 Products by Revenue
- Revenue by Payment Method
- Latest Batch Orders
- Latest Batch Timestamp (IST)

After successful pipeline execution, refreshing Power BI reflects newly processed business transactions.

![Power BI Dashboard](powerbi_dashboard.png)

---

## 📈 Incremental Pipeline Results

The pipeline successfully processed multiple new batches while preserving historical records.

| Business Metric | Initial | Updated |
|---|---:|---:|
| Total Orders | 500 | 650 |
| Total Revenue | $11.09M | $14.92M |
| Completed Orders | 144 | 192 |

The results demonstrate the flow of newly generated transactions from raw CSV files through the Medallion Architecture into the reporting layer.

All business data is synthetic and intended for demonstration purposes.

---

## 📁 Repository Structure

```text
ecommerce-de-pipeline/
│
├── dags/
│   ├── ecommerce_pipeline.py
│   └── hello_airflow.py
│
├── data/
│   ├── customers.csv
│   ├── products.csv
│   ├── orders.csv
│   └── payments.csv
│
├── databricks/
│   ├── 00_generate_daily_data.ipynb
│   ├── 01_bronze_ingestion.ipynb
│   └── 02_silver_transformation.ipynb
│
├── models/
│   ├── fct_sales.sql
│   ├── monthly_sales.sql
│   ├── schema.yml
│   └── sources.yml
│
├── scripts/
│   ├── generate_data.py
│   └── start_airflow.sh
│
├── dbt_project.yml
├── demo_ecommerce.pbix
├── architecture.png
├── airflow_success.png
├── dbt_lineage.png
├── powerbi_dashboard.png
├── .gitignore
└── README.md
```

---

## 🚀 Running the Pipeline

1. Configure the Databricks catalog, schemas, and Unity Catalog Volume.
2. Load the initial historical CSV files and initialize Bronze tables.
3. Import the Databricks notebooks and configure the job dependencies.
4. Configure the dbt deployment environment and Gold transformation job.
5. Configure the Databricks and dbt API connections in Airflow.
6. Start Airflow using the reusable startup script:

```bash
bash scripts/start_airflow.sh
```

7. Trigger the `ecommerce_end_to_end_pipeline` DAG.
8. Monitor the Databricks and dbt tasks.
9. Refresh the Power BI dashboard to visualize updated metrics.

### Schema Migration

For existing Delta tables, the batch timestamp column and required timestamp features were enabled using the following one-time SQL commands:

```sql
ALTER TABLE demo_ecommerce.ecomm_bronze.orders
ADD COLUMNS (batch_generated_at STRING);

ALTER TABLE demo_ecommerce.ecomm_silver.orders
SET TBLPROPERTIES (
    'delta.feature.timestampNtz' = 'supported'
);

ALTER TABLE demo_ecommerce.ecomm_gold_ecomm_gold.fct_sales
SET TBLPROPERTIES (
    'delta.feature.timestampNtz' = 'supported'
);
```

Historical records without batch timestamps retain NULL values.

---

## 🧠 Key Data Engineering Concepts Demonstrated

- ETL and ELT
- Medallion Architecture
- Incremental Batch Ingestion
- Delta Lake MERGE
- Idempotency
- Schema Evolution
- Primary and Foreign Key Relationships
- Data Quality Testing
- Data Lineage
- Workflow Orchestration
- REST API Integration
- Credential Management
- Data Freshness Monitoring
- Version Control
- Business Intelligence

---

## 🔮 Future Enhancements

- External source ingestion using AWS S3 or cloud object storage
- Databricks Auto Loader
- Incremental Silver and Gold transformations
- Persistent batch ingestion tracking
- Retry-safe data generation
- Automated daily scheduling
- Pipeline monitoring and failure notifications
- Automated Power BI Service refresh
- CI/CD using GitHub Actions

---

## 👨‍💻 Author

**Vivek Pathak**

A hands-on data engineering portfolio project demonstrating the complete journey from raw data ingestion to actionable business insights.

[LinkedIn](https://www.linkedin.com/in/vivek-pathak-4b1540202/)

---

⭐ If you found this project useful, feel free to star the repository!
