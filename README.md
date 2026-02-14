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