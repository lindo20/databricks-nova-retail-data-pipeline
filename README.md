
                                        # Nova Retail – End-to-End Data Engineering Pipeline

<img width="1902" height="827" alt="Nova Retail dashboard" src="https://github.com/user-attachments/assets/3a537ba8-ae33-4127-ad31-19d30343df54" />

<img width="1887" height="722" alt="Nova Retail dashboard(1)" src="https://github.com/user-attachments/assets/96cb35f1-e267-4b60-9264-61f88b7802a0" />

## Project Overview

This project implements an end-to-end retail data engineering pipeline using **Databricks, PySpark and SQL**.

The pipeline processes raw retail data through a Medallion Architecture (Bronze, Silver and Gold), transforming raw CSV files into structured, analytics-ready datasets. The final Gold tables power an interactive Databricks AI/BI dashboard.

## Architecture

The project follows the Medallion Architecture:

- **Bronze:** Ingests raw customer, product, store, date and sales data.
- **Silver:** Cleans, standardises and transforms the raw datasets.
- **Gold:** Creates aggregated datasets for business intelligence and reporting.

## Dataset

The project uses five CSV files:

- `dim_customer.csv`
- `dim_product.csv`
- `dim_store.csv`
- `dim_date.csv`
- `fact_sales.csv`

## Technologies Used

- Databricks
- Apache Spark
- PySpark
- SQL
- Delta Lake
- Git and GitHub

## Project Structure

```text
databricks-nova-retail-data-pipeline/
│
├── data/
│   └── raw/
│
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transformation.py
│   ├── 03_gold_analytics.sql
│
│
├── sql/
│ 
├── images/
│   ├── architecture.png
│   ├── dashboard.png
│
├── docs/
│   ├── data_dictionary.md
│
├── README.md
└── requirements.txt
```

## Dashboard

The Databricks AI/BI dashboard provides insights into:

- Overall sales performance
- Monthly revenue trends
- Product performance
- Store performance
- Provincial sales
- Customer performance
- Customer loyalty
- Product category performance

## Key Results

- 49,970 sales transactions processed.
- 104,192 units sold.
- R600,481,003.80 total revenue.
- R12,016.83 average transaction value.

## Author

Computer Science Honours graduate interested in Data Engineering, Data Science and AI.
