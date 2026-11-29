# Credit-Card-Fraud-Detection-Pipeline
An end-to-end real-time Credit Card Fraud Detection data engineering pipeline using Apache Kafka, PySpark Structured Streaming, and Apache Airflow to process transaction data and store results in Parquet format.
# 💳 Credit Card Fraud Detection – Real-Time Data Engineering Pipeline

An end-to-end Data Engineering project that simulates real-time credit card transaction processing using **Apache Kafka, Apache Spark Structured Streaming, and Apache Airflow**.

The pipeline ingests transaction data, publishes events to Kafka, processes streaming data with PySpark, and stores the results in Parquet format.

---

## 🚀 Project Overview

This project demonstrates a real-time data engineering workflow for credit card fraud analytics.

It uses a transaction dataset containing 1 million records and processes transactions through a Kafka-based streaming architecture.

### Key Features

- CSV transaction data ingestion
- Kafka Producer for transaction publishing
- Apache Kafka for message streaming
- PySpark Structured Streaming for data processing
- Parquet storage for processed transactions
- Apache Airflow for workflow orchestration
- Fraud and genuine transaction analysis

---

## 🏗️ Architecture

```text
              Credit Card CSV Dataset
                         |
                         v
                  Kafka Producer
                         |
                         v
                 Apache Kafka
                (card-transactions)
                         |
                         v
             Spark Structured Streaming
                         |
                         v
                 JSON Parsing
                         |
                         v
                Data Validation
                         |
                         v
                  Parquet Storage
                         |
                         v
                  Fraud Analytics

              Apache Airflow
           Workflow Orchestration
```

---

## 🛠️ Technologies Used

| Technology | Purpose |
|---|---|
| Python | Pipeline development |
| Apache Kafka 4.4.0 | Transaction streaming |
| Apache Spark 4.3.0 | Distributed data processing |
| PySpark | Structured Streaming |
| Apache Airflow 3.4.0 | Workflow orchestration |
| Parquet | Data storage |
| Pandas | Data handling |
| PyArrow | Parquet support |
| Ubuntu WSL | Development environment |

---

## 📊 Dataset Information

The project uses a credit card transaction dataset with:

- **Total Transactions:** 1,000,000
- **Original Features:** 8
- **Fraud Label:** Binary (0 or 1)

### Dataset Features

| Column | Description |
|---|---|
| distance_from_home | Distance from home |
| distance_from_last_transaction | Distance from previous transaction |
| ratio_to_median_purchase_price | Purchase price compared to median |
| repeat_retailer | Whether retailer is repeated |
| used_chip | Whether chip was used |
| used_pin_number | Whether PIN was used |
| online_order | Whether transaction was online |
| fraud | Fraud indicator |

### Initial Dataset Analysis

| Metric | Value |
|---|---:|
| Total Transactions | 1,000,000 |
| Genuine Transactions | 912,597 |
| Fraud Transactions | 87,403 |
| Fraud Percentage | 8.74% |

---

## ⚙️ Pipeline Workflow

### 1. Data Ingestion

Read transaction records from the source CSV dataset using Python.

### 2. Kafka Producer

Convert transaction records into JSON messages and publish them to the Kafka topic:

`card-transactions`

The current test configuration publishes 10,000 transactions per run.

### 3. Spark Structured Streaming

Consume Kafka messages using Spark Structured Streaming.

Processing includes:
- Reading Kafka messages
- Converting message values into JSON
- Applying a predefined schema
- Filtering invalid transaction records

### 4. Parquet Storage

Store processed transaction records in Parquet format.

Output directory:

`data/processed/streaming_transactions`

### 5. Airflow Orchestration

Airflow DAG:

`credit_card_fraud_pipeline`

Tasks:

1. `produce_transactions`
2. `process_stream`

Both tasks have successfully executed in the local Airflow environment.

---

## 📁 Project Structure

```text
credit-card-fraud-pipeline/
│
├── data/
│   ├── raw/
│   └── processed/
│
├── src/
│   ├── fraud_analysis.py
│   ├── fraud_streaming_analysis.py
│   ├── kafka_producer.py
│   ├── spark_streaming.py
│   ├── test_spark.py
│   └── verify_parquet.py
│
├── dags/
│   └── credit_card_fraud_pipeline.py
│
├── config/
├── docs/
├── checkpoints/
│
├── requirements.txt
├── .gitignore
└── README.md
```

---

## 💻 Local Setup

### Prerequisites

- Python 3
- Java 17
- Apache Kafka
- Apache Spark
- Apache Airflow

### 1. Clone Repository

```bash
git clone https://github.com/shrivastavaamancs-sys/credit-card-fraud-pipeline.git

cd credit-card-fraud-pipeline
```

### 2. Create Virtual Environment

```bash
python3 -m venv venv

source venv/bin/activate
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Add Dataset

Place the source dataset at:

`data/raw/card_transdata.csv`

The dataset is not included in this repository.

### 5. Start Kafka

Start your configured Kafka broker and ensure it is accessible at:

`localhost:9092`

Create the Kafka topic:

```bash
kafka-topics.sh --create \
  --topic card-transactions \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

### 6. Run Kafka Producer

```bash
python src/kafka_producer.py
```

### 7. Run Spark Structured Streaming

```bash
python src/spark_streaming.py
```

### 8. Verify Processed Data

```bash
python src/verify_parquet.py
```

---

## 📈 Current Implementation Results

The initial dataset analysis identified:

- 91.26% genuine transactions
- 8.74% fraudulent transactions

The streaming pipeline was tested with 10,000 Kafka messages.

The producer and Spark processing tasks were successfully orchestrated using Airflow.

---

## 🔮 Future Improvements

- Add automated data quality validation
- Implement structured logging and exception handling
- Add configurable ingestion batch sizes
- Build monitoring and alerting dashboards
- Integrate a machine learning fraud prediction model
- Deploy the pipeline to cloud infrastructure
- Add CI/CD automation

---

## ⚠️ Important Notes

- This project demonstrates a streaming data engineering pipeline.
- Fraud analytics currently uses the existing dataset fraud label.
- No machine learning model is currently trained.
- The producer uses a limited batch of 10,000 records for testing.
- Spark uses `availableNow=True` to process available Kafka data and terminate.
- Dataset, Kafka installation, virtual environment, and generated files are excluded from GitHub.

---

## 👨‍💻 Author

**Aman Shrivastava**

GitHub: [@shrivastavaamancs-sys](https://github.com/shrivastavaamancs-sys)

---

⭐ If you find this project useful, consider giving it a star!
