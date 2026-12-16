Olist E-Commerce Data Engineering Pipeline

An end-to-end data engineering project built using Databricks, PySpark, Delta Lake, and Databricks Workflows to process and analyse Brazilian e-commerce data.

Project Overview

This project implements a Medallion Architecture (Bronze, Silver, and Gold) to ingest, clean, transform, validate, and analyse Olist e-commerce data.

It also demonstrates incremental batch loading using Spark joins and Delta Lake MERGE, data quality validation, and workflow orchestration.

Architecture

flowchart TD
    A["Olist CSV Dataset"] --> B["Databricks Volumes"]
    B --> C["Bronze Layer - Raw Delta Tables"]
    C --> D["Silver Layer - Cleaned Data"]
    D --> E["Gold Layer - Business Analytics"]
    D --> F["Incremental Loading"]
    F --> G["Delta MERGE"]
    D --> H["Data Quality Checks"]
    E --> I["Databricks Workflows"]
    G --> I
    H --> I

Technologies Used

Databricks

Apache Spark

PySpark

Delta Lake

Python

Databricks Volumes

Databricks Workflows

Medallion Architecture

Dataset

Olist Brazilian E-Commerce Public Dataset

Source: Kaggle – Brazilian E-Commerce Public Dataset by Olist

The project uses three CSV files:

olist_customers_dataset.csv

olist_orders_dataset.csv

olist_order_items_dataset.csv

Source Data Volume

Dataset

Records

Customers

99,441

Orders

99,441

Order Items

112,650

Total

301,532

Data Engineering Implementation

1. Source Data Analysis

Loaded CSV files into Spark DataFrames.

Examined schemas, data types, and record counts.

Identified missing values and duplicate records.

Validated relationships between customers, orders, and order items.

2. Bronze Layer

Ingested source CSV data into Delta tables.

Created persistent Bronze tables.

Preserved the original source structure.

3. Silver Layer

Removed duplicate records using business keys.

Filtered records with missing required identifiers.

Validated customer, order, and order-item relationships.

Created cleaned Silver Delta tables.

4. Gold Layer

Created analytical tables for business reporting:

Sales KPIs

State-wise sales performance

Product performance

Customer performance

Monthly sales trends

5. Incremental Loading

Implemented incremental batch loading using:

Left Anti Join to identify records missing from the target.

Delta Lake MERGE to insert unmatched records.

Duplicate validation using order_id.

The pipeline was tested by rerunning the same loading logic and verifying that duplicate records were not introduced.

Note: This is an incremental-loading simulation using a static historical dataset, not a live streaming pipeline.

6. Data Quality

Implemented nine validation checks:

NULL validation

Duplicate customer validation

Duplicate order validation

Duplicate order-item validation

Invalid price validation

Invalid freight validation

Orders without customers

Order items without orders

Invalid order status validation

The validation results were stored in a Delta table.

7. Workflow Orchestration

Created a Databricks Workflow named Olist_Ecommerce_Data_Pipeline.

The workflow executes six sequential notebook tasks:

Source Data Analysis

Bronze Layer

Silver Layer

Gold Layer

Incremental Loading

Data Quality

Successfully executed the complete workflow.

Project Results

Data Processing

Layer / Table

Records

Bronze Customers

99,441

Bronze Orders

99,441

Bronze Order Items

112,650

Silver Customers

99,441

Silver Orders

99,441

Silver Order Items

112,650

Incremental Orders

99,441

Gold Business Metrics

Metric

Result

Total Product Sales

R$13,591,643.70

Orders with Order Items

98,666

Average Order Value

R$137.75

Total Freight Value

R$2,251,909.54

Sales revenue excludes freight. Average order value is calculated using orders with matching order items.

Data Quality Results

Nine validation checks executed.

Zero duplicate order IDs in the incremental target.

Zero invalid order statuses.

Zero invalid prices and freight values.

All nine recorded checks passed.

Repository Structure

Suggested repository organisation:

olist-ecommerce-data-engineering-pipeline/
│
├── README.md
│
├── notebooks/
│   ├── 01_Source_Data_Analysis
│   ├── 02_Bronze_Layer
│   ├── 03_Silver_Layer
│   ├── 04_Gold_Business_Analytics
│   ├── 05_Incremental_Loading
│   ├── 06_Data_Quality
│   └── 08_Final_Pipeline_Validation
│
├── architecture/
│   └── pipeline_architecture.md
│
└── screenshots/
    ├── workflow_success.png
    ├── gold_kpis.png
    └── data_quality_results.png

How to Run

Create or access a Databricks workspace.

Download the Olist dataset from Kaggle.

Upload the required CSV files to a Databricks Volume.

Create the workspace.ecommerce schema.

Import the project notebooks.

Configure the Databricks Workflow tasks and dependencies.

Run the complete pipeline.

Validate the resulting Delta tables.

Key Learning Outcomes

Working with Spark DataFrames and PySpark transformations.

Implementing Medallion Architecture.

Creating and querying Delta tables.

Performing incremental batch loading.

Using Delta Lake MERGE operations.

Implementing data quality checks.

Orchestrating notebook execution with Databricks Workflows.

Building analytical datasets for business reporting.

Author

Sunkari Pavani

GitHub: sunkaripavani22

Project: Olist E-Commerce Data Engineering Pipeline
