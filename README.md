# air-quality-pipeline
Batch processing data architecture
# Air Quality Batch Processing Pipeline

## Overview
A scalable, reliable and maintainable batch-processing 
data infrastructure for a machine learning application 
predicting air quality indices.

## Dataset
- **Source:** U.S. EPA Air Quality System (AQS) Daily Summary
- **Source Link:** Kaggle (public domain license)
- **Volume:** 5,000,000+ timestamped records
- **Coverage:** 3,000+ monitoring stations across USA
- **Pollutants:** PM2.5, PM10, NO2, CO, Ozone, SO2

## Architecture
This project adopts the Medallion Architecture pattern:
- **Bronze Layer:** Raw immutable CSV data (MinIO)
- **Silver Layer:** Cleaned and validated data (MinIO)
- **Gold Layer:** Aggregated ML features (ClickHouse)
## Microservices
| Service | Tool | Purpose |
|---|---|---|
| MS1 | Apache Airflow | Orchestrates monthly DAGs |
| MS2 | MinIO | Bronze/Silver object storage |
| MS3 | Apache Spark | Data transformation |
| MS4 | ClickHouse | Gold layer analytical DB |
| MS5 | FastAPI | REST API delivery |

## Tech Stack
- **Orchestration:** Apache Airflow 2.8.1
- **Object Store:** MinIO
- **Processing:** Apache Spark 3.5
- **Database:** ClickHouse 23
- **API:** FastAPI Python 3.11
- **IaC:** Docker Compose
- **Version Control:** GitHub
## How to Run

### Prerequisites
- Docker Desktop
- Git

### Steps

1. Clone the repository
2. Go to project folder
3. Start all containers
4. Check all containers running
5. Test API

## Security
- Docker network isolation
- MinIO bucket access policies
- API key authentication
- Secrets managed via .env file

## Project Structure
- docker-compose.yml
- airflow/dags/
- spark/jobs/
- fastapi/
- clickhouse/init/
- data/raw/

## Reference
Kleppmann, M. (2017). Designing Data-Intensive Applications. 
O'Reilly Media.
