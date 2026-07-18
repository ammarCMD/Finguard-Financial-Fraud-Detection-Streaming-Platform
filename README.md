# FinGuard Financial Fraud Detection Streaming Platform

FinGuard is an end-to-end streaming fraud detection platform that simulates financial transactions, streams them to Kafka, ingests them in Databricks, transforms them through bronze/silver/gold layers, and triggers real-time fraud alerts via email.

This project combines:
- a Python-based Kafka producer simulator,
- Confluent Cloud Kafka streaming,
- Databricks Structured Streaming pipelines,
- Neon Postgres customer data ingestion,
- Auto Loader for fraud watchlist files,
- and email notification logic for suspicious activity.

---

## Project Overview

The platform is designed to demonstrate a real-world financial fraud detection workflow.

Data flow:
1. Transaction, fraud-card, and high-value transaction events are generated locally by the Kafka producers.
2. These events are published to Confluent Kafka topics.
3. Databricks reads the Kafka stream using Spark Structured Streaming.
4. Data is stored and processed through bronze, silver, and gold layers.
5. Fraud alerts and high-value transaction alerts are generated and sent to customers using Gmail SMTP through Databricks secrets.

---

## What This Project Does

The solution simulates a fraud analytics pipeline for a banking or fintech environment.

### Main capabilities
- Generates realistic credit card transaction data.
- Produces normal transactions, fraud-card events, and high-value suspicious transactions.
- Streams events into Kafka for downstream processing.
- Ingests customer profiles from Neon Postgres.
- Loads fraud watchlist data via Databricks Auto Loader.
- Builds streaming pipelines in Databricks for:
  - bronze ingestion,
  - silver cleaning and validation,
  - gold alert generation.
- Sends email notifications to customers for detected fraud activity.

---

## Repository Structure

- [kafka_producer](kafka_producer) – Python producer scripts and dependencies.
  - [kafka_producer/producer_normal.py](kafka_producer/producer_normal.py) – produces normal transactions.
  - [kafka_producer/producer_fraud_transaction.py](kafka_producer/producer_fraud_transaction.py) – produces high-value suspicious transactions.
  - [kafka_producer/producer_fraud_card.py](kafka_producer/producer_fraud_card.py) – produces fraud-card-related events.
  - [kafka_producer/config.py](kafka_producer/config.py) – environment and Kafka configuration loader.
  - [kafka_producer/requirements.txt](kafka_producer/requirements.txt) – Python dependencies.

- [finguard_project](finguard_project) – Databricks pipeline code and notebooks.
  - [finguard_project/finguard_streaming/bronze](finguard_project/finguard_streaming/bronze) – bronze-layer ingestion logic.
  - [finguard_project/finguard_streaming/silver](finguard_project/finguard_streaming/silver) – cleaning, validation, schema shaping.
  - [finguard_project/finguard_streaming/gold](finguard_project/finguard_streaming/gold) – alert generation logic.
  - [finguard_project/finguard_streaming/alert](finguard_project/finguard_streaming/alert) – email notification pipelines.
  - [finguard_project/01_kafka_streaming_test.ipynb](finguard_project/01_kafka_streaming_test.ipynb) – Kafka read test notebook.
  - [finguard_project/02_setup_secret_scope.ipynb](finguard_project/02_setup_secret_scope.ipynb) – Databricks secret scope setup.
  - [finguard_project/03_autoloader_test.ipynb](finguard_project/03_autoloader_test.ipynb) – Auto Loader test notebook.

- [fraud_watchlist_file_generator](fraud_watchlist_file_generator) – fraud watchlist sample data.
- [customers_postgres.sql](customers_postgres.sql) – SQL script to create and load customer data in Neon Postgres.
- [FinGuard Fraud Detection Monitoring.lvdash.json](FinGuard%20Fraud%20Detection%20Monitoring.lvdash.json) – Databricks dashboard definition for monitoring fraud and transaction insights.

---

## Architecture Summary

### 1. Producer Layer
The Python producer layer simulates transactions and publishes them to Confluent Kafka.

- Normal transactions are sent by [kafka_producer/producer_normal.py](kafka_producer/producer_normal.py)
- High-value suspicious transactions are sent by [kafka_producer/producer_fraud_transaction.py](kafka_producer/producer_fraud_transaction.py)
- Fraud-card notifications are sent by [kafka_producer/producer_fraud_card.py](kafka_producer/producer_fraud_card.py)

### 2. Streaming Layer
Databricks consumes the Kafka topic and builds structured streaming tables.

- Bronze layer ingests raw Kafka events.
- Silver layer cleans and parses them into structured tables.
- Gold layer creates business-level alerts.

### 3. Customer and Watchlist Layer
- Customer data is loaded into Databricks from Neon Postgres.
- Fraud watchlist data is loaded using Auto Loader from a file location in Databricks.

### 4. Alerting Layer
The project includes email notification pipelines that recognize:
- high-value transactions, and
- fraud-card watchlist matches.

Emails are sent using Gmail SMTP with an app password stored in Databricks secrets.

### 5. Monitoring Dashboard
A Databricks dashboard named FinGuard Fraud Detection Monitoring is included as a JSON definition file: [FinGuard Fraud Detection Monitoring.lvdash.json](FinGuard%20Fraud%20Detection%20Monitoring.lvdash.json).

This dashboard visualizes:
- total alerts generated today,
- total transactions observed,
- average transaction amount,
- high-risk customers,
- alert trends over time,
- alert type breakdown,
- merchant and payment-channel distributions,
- and watchlist risk-level summaries.

It is built on the silver and gold tables in the Databricks environment, especially the customer, transaction, fraud watchlist, and alert datasets.

## Screenshots

The following images show the monitoring experience and the pipeline execution view in Databricks:

![Overview dashboard](screenshots/overview%20dashboard.png)

![Alerts dashboard](screenshots/alerts%20dashboard.png)

![Transaction dashboard](screenshots/transaction%20dashboard.png)

![Pipeline run](screenshots/pipeline%20run.png)

---

## Prerequisites

Before you begin, make sure you have:
- Python 3.9+ installed
- VS Code installed
- Access to Confluent Cloud Kafka
- A Neon Postgres database
- A Databricks workspace with a cluster
- A Gmail account that can send mail using an app password

---

## Local Setup

### 1. Clone the repository

```bash
git clone <your-repo-url>
cd Finguard-Financial-Fraud-Detection-Streaming-Platform
```

### 2. Open the producer folder in VS Code

Open [kafka_producer](kafka_producer) in Visual Studio Code.

### 3. Create and activate a virtual environment

On Windows:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

On macOS/Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### 4. Install dependencies

```bash
pip install -r requirements.txt
```

### 5. Configure environment variables

Create a file named `.env` inside [kafka_producer](kafka_producer) with the following fields:

```env
BOOTSTRAP_SERVERS=your-bootstrap-servers:9092
API_KEY=your-confluent-api-key
API_SECRET=your-confluent-api-secret
TOPIC_NAME=credit_card_transactions
TRANSACTIONS_PER_SECOND=5
FRAUD_PERCENTAGE=0.08
TOTAL_CUSTOMERS=1000
TOTAL_MERCHANTS=200
RANDOM_SEED=42
```

> Replace the placeholder values with your real Confluent credentials.

---

## Run the Kafka Producers

Open separate terminals and run the producers.

### Normal transaction stream

```bash
python producer_normal.py
```

### High-value transaction stream

```bash
python producer_fraud_transaction.py
```

### Fraud-card alert stream

```bash
python producer_fraud_card.py
```

These scripts will publish JSON events to your Kafka topic so Databricks can consume them.

---

## Database Setup with Neon Postgres

### 1. Create a Neon Postgres database
Create a new database in Neon and copy the connection string.

### 2. Load customer data
Run the SQL in [customers_postgres.sql](customers_postgres.sql) in your Neon database.

This script:
- creates the customers table,
- inserts customer profile data,
- and provides the email and transaction limit fields used by the alerting pipeline.

### 3. Connect Neon to Databricks
Use your Neon connection string in Databricks to create a customer ingestion connection using Lakeflow Connect or another supported ingestion mechanism.

This step makes customer reference data available in Databricks as a streaming or batch source.

---

## Databricks Setup

### 1. Create a secret scope
Use the notebook [finguard_project/02_setup_secret_scope.ipynb](finguard_project/02_setup_secret_scope.ipynb) to create a secret scope in Databricks.

Store at least these secrets:
- `kafka_connection_details` – JSON containing Kafka bootstrap servers, API key, API secret, and topic.
- `gmail_api_key` – your Gmail app password or SMTP token.

Example secret payload for Kafka:

```json
{
  "bootstrap_servers": "your-bootstrap-servers:9092",
  "api_key": "your-api-key",
  "api_secret": "your-api-secret",
  "topic": "credit_card_transactions"
}
```

### 2. Test Kafka connection
Use [finguard_project/01_kafka_streaming_test.ipynb](finguard_project/01_kafka_streaming_test.ipynb) to validate that Databricks can connect to Kafka and read the topics.

### 3. Test Auto Loader
Use [finguard_project/03_autoloader_test.ipynb](finguard_project/03_autoloader_test.ipynb) to verify that the fraud watchlist files can be ingested.

### 4. Configure the fraud watchlist path
The bronze ingestion pipeline in [finguard_project/finguard_streaming/bronze/fraud_watchlist_bronze.py](finguard_project/finguard_streaming/bronze/fraud_watchlist_bronze.py) reads data from a Databricks volume path. Make sure the source files exist in that location before running the pipeline.

### 5. Import the dashboard
In Databricks, import the JSON file [FinGuard Fraud Detection Monitoring.lvdash.json](FinGuard%20Fraud%20Detection%20Monitoring.lvdash.json) as a dashboard definition. Once imported, the dashboard will connect to the relevant SQL tables and render the monitoring visuals.

---

## How the Streaming Pipeline Works

### Bronze Layer
The bronze layer ingests raw data from the sources:
- Kafka transactions stream
- fraud watchlist files via Auto Loader
- customer data from Neon Postgres

The bronze tables are defined in:
- [finguard_project/finguard_streaming/bronze/transactions_bronze.py](finguard_project/finguard_streaming/bronze/transactions_bronze.py)
- [finguard_project/finguard_streaming/bronze/fraud_watchlist_bronze.py](finguard_project/finguard_streaming/bronze/fraud_watchlist_bronze.py)

### Silver Layer
The silver layer cleans, validates, and structures the data.

Key transformations include:
- parsing JSON transaction payloads,
- validating required columns,
- converting timestamps,
- and preparing the data for alerting.

Relevant files:
- [finguard_project/finguard_streaming/silver/transactions_silver.py](finguard_project/finguard_streaming/silver/transactions_silver.py)
- [finguard_project/finguard_streaming/silver/fraud_watchlist_silver.py](finguard_project/finguard_streaming/silver/fraud_watchlist_silver.py)
- [finguard_project/finguard_streaming/silver/customers_silver.py](finguard_project/finguard_streaming/silver/customers_silver.py)

### Gold Layer
The gold layer creates alerts for business use cases.

Two important gold tables are:
- [finguard_project/finguard_streaming/gold/high_value_transactions_alert.py](finguard_project/finguard_streaming/gold/high_value_transactions_alert.py) – detects transactions that exceed a customer’s configured limit.
- [finguard_project/finguard_streaming/gold/fraud_card_alert.py](finguard_project/finguard_streaming/gold/fraud_card_alert.py) – joins transactions with the fraud watchlist to identify suspicious card activity.

### Alerting Layer
Email notifications are sent by:
- [finguard_project/finguard_streaming/alert/high_value_transaction_notifier.py](finguard_project/finguard_streaming/alert/high_value_transaction_notifier.py)
- [finguard_project/finguard_streaming/alert/fraud_card_alert_email_notifier.py](finguard_project/finguard_streaming/alert/fraud_card_alert_email_notifier.py)

These pipelines read the gold-layer alert tables and send details to customers using Gmail SMTP.

---

## End-to-End Execution Flow

To reproduce the full workflow:

1. Start the Kafka producers locally.
2. Ensure your Confluent topic is receiving events.
3. Create the Neon database and load the customer dataset.
4. Configure Databricks secret scope and connect Kafka + Gmail secrets.
5. Run the Databricks streaming pipelines for bronze, silver, and gold layers.
6. Observe generated alerts and sent emails.

---

## Notes for Reproduction

- The project expects a working Kafka connection and valid credentials.
- The fraud watchlist files must be placed in the Databricks source location expected by Auto Loader.
- If you change the topic name or secret scope name, update the relevant code in the Databricks notebooks and pipeline definitions.
- The project is best run in a Databricks workspace with a cluster that supports Spark Structured Streaming and Delta tables.

---

## Future Enhancements

Possible next steps for the project:
- add schema validation for incoming events,
- move secrets to a more secure production secret management solution,
- deploy the pipelines to production Databricks jobs,
- add dashboarding for fraud insights,
- and expand the fraud rule engine to support more advanced detection logic.

---

## Summary

FinGuard demonstrates how a modern fraud detection system can be built using:
- streaming producers,
- Kafka messaging,
- Databricks processing,
- Delta-style medallion architecture,
- and real-time alerting.

It is a strong example of how to connect event generation, data ingestion, fraud logic, and customer notification into one end-to-end streaming workflow.
