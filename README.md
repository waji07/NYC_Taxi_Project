# NYC Taxi Data Pipeline 🚖

## Overview
This project builds an end-to-end data engineering pipeline using **Apache Airflow** (running in Docker) to process NYC Taxi trip data.  
The pipeline downloads monthly datasets, cleans and transforms them, and loads them into a Postgres database for analytics.

## Features
- Automated monthly ingestion of NYC Taxi data
- Data cleansing and transformation with Pandas
- Loading into Postgres with SQLAlchemy
- Modular DAG design for easy monitoring in Airflow UI
- Dockerized setup for reproducibility

## Project Structure


## Setup Instructions
1. Install Docker Desktop (Linux containers mode).
2. Start services:
   ```bash
   docker-compose up airflow-init
   docker-compose up


docker-compose run airflow-webserver airflow users create \
  --username admin --firstname Waji --lastname Admin \
  --role Admin --email admin@example.com --password admin



---

## 🔹 Clean Airflow Logs

Since logs can grow quickly, you should clear them before committing:

```bash
# Remove all logs
rm -rf logs/*

# Or inside container
docker-compose exec airflow-webserver bash -c "rm -rf /opt/airflow/logs/*"