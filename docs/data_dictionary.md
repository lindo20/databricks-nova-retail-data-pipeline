# Nova Retail – Data Dictionary

## Overview

This document describes the datasets used in the Nova Retail Data Engineering Pipeline.

## Source Datasets

| Dataset | Description |
|---|---|
| dim_customer | Contains customer information. |
| dim_product | Contains product information. |
| dim_store | Contains store information. |
| dim_date | Contains date-related information. |
| fact_sales | Contains retail sales transactions. |

## Data Architecture

The datasets are processed through three layers:

- **Bronze:** Raw data ingestion.
- **Silver:** Data cleaning and transformation.
- **Gold:** Business analytics and reporting.

## Data Usage

The Gold layer supports retail business analysis, including sales performance, product performance, store performance and customer insights.
