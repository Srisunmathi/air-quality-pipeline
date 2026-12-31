# air-quality-pipeline
Batch processing data architecture
# 🌍 Air Quality Batch Processing Pipeline

[![Python](https://img.shields.io/badge/Python-3.11-blue)]()
[![Spark](https://img.shields.io/badge/Apache%20Spark-3.5.0-orange)]()
[![Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8-green)]()
[![Docker](https://img.shields.io/badge/Docker-Compose-blue)]()

## 📋 Overview

A scalable, reliable and maintainable batch-processing 
data infrastructure for a machine learning application 
predicting air quality indices across the United States.

This project implements the Medallion Architecture 
(Bronze/Silver/Gold) across four isolated Docker 
microservices, orchestrated via Docker Compose 
as Infrastructure as Code.

---

## 🎯 Key Results

| Metric | Value |
|---|---|
| Raw records loaded | 139,032 |
| Records after cleaning | 9,314 |
| Rolling averages | 7-day and 30-day |
| Microservices | 4 containers |
| Pipeline layers | Bronze/Silver/Gold |
## 🏗️ Architecture

---

## 🔧 Microservices

| Service | Tool | Purpose |
|---|---|---|
| MS1 | Apache Airflow | Monthly DAG scheduling |
| MS2 | Apache Spark 3.5.0 | Batch transformation |
| MS3 | ClickHouse | Gold layer storage |
| MS4 | FastAPI | REST API delivery |

---

## 📊 Dataset

| Attribute | Detail |
|---|---|
| **Name** | EPA Air Quality System Daily Summary |
| **Source** | EPA Open Data Portal |
| **File** | daily_88101_2020.csv (PM2.5) |
| **Size** | 49.88 MB |
| **Records** | 139,032 timestamped measurements |
| **Coverage** | USA monitoring stations |
| **Timestamp** | Date Local (daily) |
| **License** | U.S. Public Domain |

---

## 🥉🥈🥇 Medallion Layers

### Bronze Layer (data/raw/)
- Raw immutable CSV data
- Never modified or deleted
- Full reprocessing possible

### Silver Layer (data/silver/)
- Null values removed
- Column types cast correctly
- Duplicates removed
- 9,314 clean records
- Stored as Parquet format

### Gold Layer (data/gold/)
- Station level aggregations
- 7-day rolling AQI averages
- 30-day rolling AQI averages
- ML-ready feature set
- Stored as Parquet format
---

## 🚀 How to Run

### Prerequisites
- Docker Desktop
- Git
- GitHub Codespaces (recommended)

### Steps

**1. Clone the repository**

git clone https://github.com/Srisunmathi/air-quality-pipeline.git
cd air-quality-pipeline

**2. Start all containers**

docker-compose up -d

**3. Check all containers running**

docker-compose ps

**4. Run Bronze to Silver job**

docker exec spark bash -c "spark-submit /home/jovyan/jobs/bronze_to_silver.py"

**5. Run Silver to Gold job**

docker exec spark bash -c "spark-submit /home/jovyan/jobs/silver_to_gold.py"

**6. Test API**

curl -H "x-api-key: myapikey123" http://localhost:8000/health

### Expected Output

{"status":"healthy","service":"Air Quality API"}

---

## 🔐 Security

| Concern | Solution |
|---|---|
| Network isolation | Docker bridge network |
| API authentication | API key header |
| Secrets management | .env file (gitignored) |
| Data governance | Bronze layer immutability |
| Access control | ClickHouse user policies |

---

## ⚠️ Architecture Note

| Component | Phase 1 Plan | Phase 2 Reality |
|---|---|---|
| Bronze Store | MinIO | Local folder (data/raw/) |
| Silver Store | MinIO | Local Parquet (data/silver/) |
| Gold Store | ClickHouse | ClickHouse ✅ |
| API | FastAPI | FastAPI ✅ |
| Orchestration | Airflow | Airflow ✅ |

> MinIO was planned as S3-compatible object storage.
> During implementation in GitHub Codespaces,
> the MinIO Docker image was inaccessible due to
> registry authentication restrictions.
> Local Parquet folder storage was used as a
> functionally equivalent substitute, preserving
> the Medallion pattern's logical integrity.

---

## 📁 Project Structure


---

## 📚 Reference

Kleppmann, M. (2017). Designing Data-Intensive 
Applications: The Big Ideas Behind Reliable, 
Scalable, and Maintainable Systems. 
O'Reilly Media.

---

## 👩‍💻 Author

**Srisunmathi**
Data Engineering — DLMDSEDE02
IU International University

