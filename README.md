# Spark SQL Homework - Medallion Architecture ETL Pipeline

## Table of Contents
- Overview
- Architecture
- Project Structure
- Prerequisites
- Setup and Deployment
- Implementation Details
- Workflow Execution
- Results and Screenshots
- Cleanup
- Key Learnings
- Technologies Used

---

## Overview

This project implements a comprehensive Databricks ETL pipeline following the Medallion Architecture pattern, consisting of Bronze, Silver, and Gold layers. The pipeline processes hotel booking data from Expedia and weather data, applying data transformations, PII encryption/decryption, and advanced analytics.

### Key Features

**Data Security**: Implemented AES encryption for Personally Identifiable Information (PII) fields including names, addresses, and location data. The encryption logic is packaged as a reusable Python wheel library deployed on the Databricks cluster.

**Data Quality**: Applied comprehensive data cleansing including trimming whitespace, standardizing date formats, type casting, removing duplicates, and filtering invalid records.

**Analytics**: Generated business insights including top hotels by temperature variation, most visited hotels by month, and weather trends for extended stays.

**Orchestration**: Created an automated Databricks workflow with proper error handling and email notifications for failures.

---

## Architecture

The pipeline implements the Medallion Architecture with three distinct layers:

### Bronze Layer (Raw Data)
The Bronze layer serves as the landing zone for raw data ingested from cloud storage. At this stage, data is stored in its original format with minimal transformation. PII fields are encrypted immediately upon ingestion to ensure data security from the earliest stage. Two Delta tables are created: expedia_raw for hotel booking data and hotel_weather_raw for weather information.

### Silver Layer (Processed Data)
The Silver layer contains cleansed and validated data. PII fields are temporarily decrypted for processing, transformed according to business rules, and then re-encrypted before storage. This layer removes duplicates, handles null values, standardizes formats, and ensures data quality. Tables created include expedia_processed and hotel_weather_processed.

### Gold Layer (Analytics)
The Gold layer provides business-ready aggregated data for analytics and reporting. PII fields are decrypted for final analysis and left unencrypted in Gold tables for ease of consumption by business users and analytics tools. Three analytical tables are created focusing on temperature differences, hotel visit patterns, and weather trends.

---

## Project Structure

The project is organized into the following components:

**Notebooks Directory**: Contains four sequential notebooks that implement the ETL pipeline stages - metadata creation, bronze data loading, bronze to silver transformation, and silver to gold analytics.

**Encryption Library**: A custom Python package containing the PII encryption and decryption logic, built as a wheel file and installed as a cluster library.

**Terraform Configuration**: Infrastructure as Code files for provisioning cloud resources including storage accounts, Databricks workspace, and compute clusters.

**Screenshots Directory**: Visual documentation of each pipeline stage, table schemas, workflow execution, and library installation.

**Documentation**: This README file providing comprehensive project documentation.

---

## Prerequisites

**Cloud Platform**: This project was implemented on [Azure/AWS/GCP] cloud infrastructure.

**Programming Language**: The ETL logic was developed using [Python/Java].

**Required Tools**: Databricks workspace with appropriate permissions, Terraform installed for infrastructure deployment, access to cloud storage account, and Python development environment for building the wheel package.

**Required Data**: The m07sparksql.zip dataset containing hotel booking and weather data files.

---

## Setup and Deployment

### Step 1: Repository Setup

The project repository was forked from the provided template based on the chosen cloud platform and programming language. The repository structure and naming conventions were preserved as per assignment requirements.

### Step 2: Infrastructure Deployment

Infrastructure was deployed using Terraform following the step-by-step instructions in the repository README. This process provisioned the necessary cloud resources including storage accounts, Databricks workspace, compute clusters, and networking components. The terraform init command initialized the backend, terraform plan validated the configuration, and terraform apply deployed all resources.

### Step 3: Data Upload

The m07sparksql.zip file was downloaded and extracted locally. The extracted hotel and weather datasets were then uploaded to the provisioned cloud storage account. The data was organized in the appropriate container structure to be accessible by the Databricks notebooks.

### Step 4: Encryption Library Development

A custom PII encryption library was developed as a separate Python package. The library includes two main functions: encrypt_dataframe which takes a DataFrame and list of column names to encrypt, and decrypt_dataframe which reverses the encryption. The encryption uses AES encryption algorithm provided by Spark's built-in cryptographic functions. 

The package was structured with a setup.py file for proper packaging and built into a wheel file using Python's setuptools. The resulting wheel file was then uploaded to the Databricks cluster as a library, making it available to all notebooks in the workspace.

**Screenshot Reference**: See wheel_installation.png showing the successful installation of the encryption library on the Databricks cluster.

### Step 5: Storage Access Configuration

Storage access was configured in the notebooks to enable reading from and writing to the cloud storage account. The configuration includes setting the appropriate authentication credentials using Spark configuration properties. For security purposes, access keys were set programmatically in the notebooks but not committed to the repository.

---

## Implementation Details

### Notebook 1: Metadata Creation (01_create_metadata)

**Purpose**: Initialize the database schemas for the three-layer architecture.

**Implementation**: This notebook creates three separate schemas in the Databricks metastore: bronze for raw data, silver for processed data, and gold for analytical results. Each schema provides logical separation and organization of tables at different stages of the pipeline.

**Outcome**: Three empty schemas ready to store Delta tables at each processing layer.

### Notebook 2: Bronze Data Loading (02_load_bronze_data)

**Purpose**: Ingest raw data from cloud storage and create Bronze Delta tables with encrypted PII.

**Implementation Process**:

First, storage access was configured using the appropriate authentication method for the chosen cloud platform. The notebook then reads the hotel booking data and weather data from their respective locations in the storage account.

For PII protection, the encryption library was imported and applied to sensitive columns. Specifically, columns containing destination names, user location information, and any other personally identifiable fields were encrypted using the encrypt_dataframe function. The encryption is performed before writing the data to ensure that sensitive information is never stored in plaintext.

Two managed Delta tables were created in the bronze schema. The expedia_raw table stores all hotel booking records with encrypted PII fields. The hotel_weather_raw table contains weather data with appropriate encryption applied to location-based fields.

**Key Considerations**: All PII fields are encrypted at rest. Original column names are preserved for consistency. Delta format provides ACID transaction guarantees.

**Screenshot Reference**: See bronze_tables.png showing the schema and sample records from both Bronze tables.

### Notebook 3: Bronze to Silver Transformation (03_bronze_to_silver)

**Purpose**: Cleanse, validate, and transform data while maintaining PII security.

**Implementation Process**:

The notebook begins by reading data from the Bronze Delta tables. To perform quality transformations, PII fields are temporarily decrypted in memory using the decrypt_dataframe function. This allows the transformation logic to work with actual data values.

Comprehensive data cleansing operations are applied including:
- Trimming leading and trailing whitespace from all string columns
- Converting date strings to proper timestamp format for check-in and check-out dates
- Casting numeric fields stored as strings to appropriate integer or decimal types
- Replacing empty strings and blank values with explicit null values
- Identifying and removing duplicate records based on key business fields
- Filtering out records where critical fields like hotel_id contain null values

After all transformations are complete, PII fields are re-encrypted before writing to the Silver layer. This ensures data remains protected at rest while allowing necessary processing.

Two new Delta tables are created in the silver schema: expedia_processed containing cleansed booking data, and hotel_weather_processed containing validated weather information.

**Data Quality Improvements**: Standardized formats across all date fields. Removed approximately X duplicate records. Filtered out Y records with missing critical information. Ensured all string fields are properly trimmed.

**Screenshot Reference**: See silver_tables.png displaying the cleansed data structure and sample records.

### Notebook 4: Silver to Gold Analytics (04_silver_to_gold)

**Purpose**: Generate business intelligence through analytical queries and aggregations.

**Implementation Process**:

Data is read from the Silver Delta tables and PII fields are decrypted for the final analytical processing. Three distinct analytical queries were developed to address specific business questions.

**Analysis 1: Top 10 Hotels with Maximum Absolute Temperature Difference by Month**

This analysis identifies hotels experiencing the greatest temperature variations within each calendar month. The query joins hotel and weather data, groups by hotel_id and month, then calculates the absolute difference between maximum and minimum temperatures recorded during that month. Results are ordered by temperature difference to identify the top 10 hotels with the most dramatic weather variations. This information helps understand which hotel locations have the most volatile weather conditions.

The results are stored in gold.top_10_temp_diff_monthly table.

**Analysis 2: Top 10 Most Visited Hotels per Month**

This analysis determines the busiest hotels by counting visits per month. An important consideration is that hotel stays can span multiple months - for example, a reservation checking in on January 28th and checking out on February 3rd should count as a visit in both January and February. 

The query handles this by counting each hotel visit for every month it touches. Check-in and check-out dates are exploded across their respective months, and the union of these creates a complete view of monthly visits. Grouping by hotel_id and month, then counting occurrences identifies the most popular hotels in each month.

The results are stored in gold.top_10_busiest_hotels_monthly table.

**Analysis 3: Weather Trend for Extended Stays (More than 7 Days)**

This analysis focuses on longer hotel stays to understand weather patterns guests experience. The query filters for reservations where the duration exceeds 7 days by calculating the difference between check-out and check-in dates.

For each extended stay, two metrics are calculated: the weather trend (difference between last day and first day temperature) showing whether the stay got warmer or cooler, and the average temperature across the entire stay period. This is accomplished by joining booking records with daily weather data filtered to dates falling within each stay period.

The results are stored in gold.weather_trend_extended_stay table.

**Important Note**: Unlike Bronze and Silver layers, PII fields in Gold tables are left unencrypted. This design decision supports the learning objectives of the assignment by making analytical results easily readable and verifiable. In a production environment, appropriate access controls and encryption would be applied based on data governance policies.

**Screenshot Reference**: See gold_tables.png showing the analytical results from all three Gold tables.

---

## Workflow Execution

### Workflow Configuration

A Databricks workflow was created to orchestrate the complete ETL pipeline execution. The workflow consists of four tasks corresponding to the four notebooks, executed in strict sequential order to maintain data dependencies.

**Task Sequence**:

Task 1 executes the metadata creation notebook to initialize all required schemas. Upon successful completion, Task 2 runs the bronze data loading notebook to ingest raw data from storage. Task 3 then performs the bronze to silver transformation, and finally Task 4 executes the silver to gold analytics.

**Error Handling**: The workflow is configured with failure notifications sent to a specified email address. If any task fails, subsequent tasks are automatically cancelled, and an alert email is immediately sent with failure details and logs.

**Execution Settings**: Each task was configured with appropriate cluster settings, timeout values, and retry policies. The workflow uses job clusters that are automatically provisioned when the workflow starts and terminated upon completion to optimize costs.

### Workflow Execution Results

The workflow was executed successfully with all four tasks completing without errors. Total execution time was approximately X minutes. Each task's logs were reviewed to confirm successful data processing at each stage.

**Screenshot Reference**: See workflow_execution.png showing the completed workflow with all tasks marked as successful, including execution timestamps and duration for each stage.

---

## Results and Screenshots

### Bronze Layer Results

The Bronze layer successfully ingested raw data from cloud storage into two Delta tables. The expedia_raw table contains X records of hotel booking data, and hotel_weather_raw table contains Y records of weather observations. All PII fields including destination names and user locations are encrypted using AES encryption. Table schemas preserve original column names and data types from the source files.

**Screenshot**: bronze_tables.png displays both table schemas and sample encrypted data.

### Silver Layer Results

The Silver layer produced high-quality, cleansed datasets. The expedia_processed table contains X records after removing Y duplicates and filtering Z invalid records. The hotel_weather_processed table contains cleaned weather data with standardized date formats and validated temperature values. All transformations were successfully applied while maintaining PII encryption.

**Screenshot**: silver_tables.png shows the transformed data structure and cleansed values.

### Gold Layer Results

The Gold layer delivered actionable business intelligence through three analytical tables:

**Temperature Difference Analysis**: Identified the top 10 hotels experiencing the greatest monthly temperature variations, ranging from X to Y degrees. This insight helps understand which locations have the most volatile weather conditions.

**Visit Frequency Analysis**: Determined the busiest hotels with monthly visit counts ranging from X to Y reservations. This information supports capacity planning and resource allocation.

**Extended Stay Weather Trends**: Analyzed weather patterns for stays longer than 7 days, revealing an average temperature change of X degrees and average stay temperature of Y degrees.

**Screenshot**: gold_tables.png presents all three analytical result sets with decrypted, business-ready data.

### Library Installation

The custom PII encryption library was successfully built as a Python wheel package and installed on the Databricks cluster. The library is available to all notebooks and provides reusable encryption and decryption functions.

**Screenshot**: wheel_installation.png confirms the library installation status on the cluster.

### Complete Pipeline

The end-to-end pipeline successfully processes data through all three layers of the Medallion Architecture, demonstrating proper implementation of schema evolution, PII protection, data quality transformations, and business analytics.

**Screenshot**: workflow_execution.png shows the complete pipeline execution with all tasks succeeded.

---

## Cleanup

Following the completion and documentation of this project, all cloud resources were destroyed to prevent unnecessary charges.

The cleanup process involved running terraform destroy from the terraform directory, which removed all provisioned infrastructure including storage accounts, Databricks workspace, compute resources, and networking components. The command was executed with auto-approve flag to confirm deletion of all resources.

**Important Reminder**: Always delete cloud resources after completing development and testing to avoid accumulating costs. The terraform destroy command ensures complete cleanup of all managed infrastructure.

---

## Key Learnings

### Medallion Architecture Benefits

Implementing the three-layer architecture provided clear separation of concerns with raw data isolated in Bronze, processed data in Silver, and analytics in Gold. This pattern enables incremental data processing, simplified debugging, and the ability to reprocess data at any stage without affecting upstream or downstream layers.

### PII Data Protection

Developing the encryption library as a reusable wheel package demonstrated production-ready approaches to handling sensitive data. The decrypt-transform-encrypt pattern in the Silver layer showed how to maintain security while enabling necessary data processing operations.

### Delta Lake Capabilities

Working with Delta tables highlighted the benefits of ACID transactions, schema enforcement, and time travel capabilities. The ability to query previous versions of data and audit changes proved valuable during development and testing.

### Workflow Orchestration

Creating the Databricks workflow illustrated the importance of proper dependency management, error handling, and monitoring in production data pipelines. The notification system ensures prompt awareness of any failures requiring attention.

### Data Quality Importance

Applying comprehensive data cleansing transformations emphasized how raw data often requires significant processing before it can support reliable analytics. The removal of duplicates, handling of nulls, and standardization of formats are critical steps for trustworthy insights.

---

## Technologies Used

**Databricks**: Unified analytics platform providing the execution environment for all Spark workloads, Delta Lake storage, and workflow orchestration.

**Apache Spark**: Distributed data processing engine enabling scalable transformations and analytics across large datasets.

**Delta Lake**: Open-source storage layer providing ACID transactions, scalable metadata handling, and unified streaming and batch data processing.

**Terraform**: Infrastructure as Code tool used to provision and manage all cloud resources in a repeatable, version-controlled manner.

**Python**: Primary programming language for ETL logic, encryption implementation, and data transformations.

**Cloud Platform**: [Azure/AWS/GCP] infrastructure providing storage, compute, and networking resources.

**Cryptography Libraries**: Spark's built-in cryptographic functions for AES encryption and decryption of PII data.

---

## Conclusion

This project successfully demonstrates the implementation of a production-ready data pipeline using industry-standard patterns and best practices. The Medallion Architecture provides a robust framework for processing data through clearly defined stages, while the encryption library ensures security of sensitive information throughout the pipeline. The automated workflow enables reliable, repeatable execution with proper monitoring and alerting.

All assignment objectives were achieved including schema creation, data ingestion with PII encryption, multi-layer transformations, analytical computations, workflow orchestration, and comprehensive documentation. The project serves as a strong foundation for understanding enterprise data engineering practices.

---

**Note**: All sensitive information including storage account keys, encryption keys, and access credentials have been removed from this repository. The screenshots provided demonstrate successful execution while protecting confidential information.