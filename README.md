# Stock Market ETL Pipeline with Apache Airflow

## Project Overview
This project is an ETL pipeline that extracts stock market data from the Massive API, transforms it into a structured format, and loads it into a PostgreSQL database using Apache Airflow.

## Tech Stack
- Python
- Apache Airflow
- PostgreSQL
- Pandas
- SQLAlchemy
- Massive API

## Pipeline Workflow
Extract → Transform → Load

## Features
- Fetches hourly stock data
- Cleans and transforms data
- Loads data into PostgreSQL
- Automated using Airflow DAGs

## Project Structure
```text
stock-market-etl-airflow/
├── dags/
├── notebooks/
├── screenshots/
├── README.md
├── requirements.txt
└── .gitignore
```

## Screenshots
(Add your screenshots here)

## Future Improvements
- Multiple stock tickers
- Incremental loading
- Better error handling
