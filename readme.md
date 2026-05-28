# A Real-Time Phishing Detection Framework Using Honeypot Telemetry, Streaming Analytics, and Multi-Model AI Fusion for NHS

#  Honeypot to Kafka then to Databricks Streaming Pipeline

##  Overview.

This project implements an end-to-end **cybersecurity data pipeline** that captures attack data from a honeypot environment, streams it through Kafka, and processes it in Databricks for analytics and machine learning.

The system is designed to:

* Capture phishing email attacker using honeypots 
* Stream logs in real-time via Kafka
* Process and clean data using Apache-Spark
* Build ML models for threat detection of phishing email attack 

---

##  Architecture

![Pipeline Architecture](./architecture.png)

###  Flow diagram Summary

1. **Honeypot Layer**

   * Simulated vulnerable services capture attacker mail activity
   * Logs are collected and forwarded using Fluent Bit

2. **Kafka Streaming Layer**

   * Processes incoming logs into structured topics
   * Categorizes events like:

     * phishing_credential
     * phishing_payment
     * phishing_malware
     * phishing_data

3. **Databricks Layer**

   * Ingests streaming data
   * Cleans and labels datasets
   * Builds, validates and Test the ML models

---

## Project Structure

```bash
.
├── databrick-notebook/
│   └── 1-notebook-kafka-to-Databrick.py
├── data-extraction-pipeline-fluent-bit.conf
├── fluent-docker-compose-bit.yaml
├── installation-of-honeypot.sh
├── kafka-docker-compose.yaml
├── parse.yaml
└── README.md
```

---

##  Components

###  Honeypot Layer

* **Debian-based environment**
* Dockerized honeypot mail services
* Captures:

     * phishing_credential
     * phishing_payment
     * phishing_malware
     * phishing_data

###  Fluent Bit (Log Forwarder)

* Collects logs from honeypot containers
* Filters and parses logs
* Sends structured logs to Kafka

###  Kafka Streaming

* Acts as a real-time data pipeline
* Topics include:

      * `phishing_credential`
     * `phishing_payment`
     * `phishing_malware`
     * `phishing_data`

### Databricks

* Data ingestion via streaming
* Data cleaning using Spark
* ML pipeline:

  * Training
  * Validation
  * Testing

---

## Setup Instructions

### 1 Install Honeypot

```bash
chmod +x installation-of-honeypot.sh
./installation-of-honeypot.sh
```

---

### 2️ Start Kafka

```bash
docker-compose -f kafka-docker-compose.yaml up -d
```

---

### 3️ Start Fluent Bit

```bash
docker-compose -f fluent-docker-compose-bit.yaml up -d
```

---

### 4️ Configure Parsing

Ensure `parse.yaml` is correctly mapped in Fluent Bit config:

* Defines log structure
* Extracts fields from honeypot logs

---

### 5️ Run Databricks Notebook

Upload and execute:

```
databrick-notebook/1-notebook-kafka-to-Databrick.py
```

This notebook:

* Connects to Kafka
* Streams data into Delta Lake
* Performs transformations and ML prep

---

##  Data Pipeline Stages

### 🔹 Data Ingestion

* Kafka streams raw logs
* Databricks consumes via structured streaming

### 🔹 Data Cleaning & Labeling

* Remove noise
* Normalize fields
* Label attack types

### 🔹 Machine Learning

* Feature engineering
* Model training
* Validation & testing

---

---

##  Use Cases

* Intrusion detection systems (IDS) basically for 
* Threat intelligence pipelines
* Security analytics dashboards
* ML-based anomaly detection





