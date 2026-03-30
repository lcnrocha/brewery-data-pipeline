# 🍺 Brewery Data Pipeline (Medallion Architecture)

## 📌 Overview

This project implements a complete data pipeline that ingests data from the Open Brewery DB API, processes it through a Medallion Architecture (Bronze, Silver, Gold), and orchestrates the workflow using Apache Airflow.

The goal is to demonstrate best practices in data engineering, including data ingestion, transformation, partitioning, orchestration, error handling, and code organization.

---

## 🏗️ Architecture

The pipeline follows the Medallion Architecture:

```
API → Bronze → Silver → Gold
```

### 🥉 Bronze Layer (Raw Data)

* Stores raw data from the API
* Format: JSON
* No transformations applied
* Ensures data traceability and reproducibility

### 🥈 Silver Layer (Curated Data)

* Cleans and filters invalid records
* Standardizes schema
* Stores data in Parquet format (columnar)
* Partitioned by:

  * `country`
  * `state`

### 🥇 Gold Layer (Analytics)

* Aggregated dataset
* Metric:

  * Number of breweries by type and location
* Optimized for analytics and querying

---

## ⚙️ Tech Stack

* Python
* Apache Airflow (orchestration)
* Docker & Docker Compose
* PyArrow (columnar storage)
* Open Brewery DB API

---

## 🔄 Pipeline Workflow

The pipeline is orchestrated using Apache Airflow with the following steps:

1. **Extract**

   * Fetches data from the Open Brewery API
   * Uses proper pagination (`page`, `per_page`)
   * Handles API errors with retries and exceptions
   * Run 
   ```bash
      Local:
      python src/extract.py --base_path ./data

      Airflow:
      python extract.py --base_path /opt/airflow/data
  ```

2. **Transform (Silver)**

   * Filters invalid records
   * Selects relevant fields
   * Writes partitioned Parquet dataset
   * Run 
   ```bash
      Local:
      python src/transform.py --base_path ./data

      Airflow:
      python transform.py --base_path /opt/airflow/data
  ```

3. **Aggregate (Gold)**

   * Groups data by:

     * country
     * state
     * brewery_type
   * Computes total breweries per group
   * Run 
   ```bash
      Local:
      python src/aggregate.py --base_path ./data

      Airflow:
      python aggregate.py --base_path /opt/airflow/data
  ```

  

---

## 📂 Project Structure

```
brewery-data-pipeline/
├── dags/
│   └── brewery_pipeline_dag.py
├── src/
│   ├── extract.py
│   ├── transform.py
│   └── aggregate.py
├── data/
│   ├── bronze/
│   ├── silver/
│   └── gold/
├── docker-compose.yaml
├── .env
├── requirements.txt
├── .gitignore
└── README.md
```

---

## 🚀 How to Run

### 1. Clone the repository

```bash
git clone https://github.com/lcnrocha/brewery-data-pipeline.git
cd brewery-data-pipeline
```

### 2. Start Airflow with Docker

```bash
docker compose up airflow-init
docker compose up
```

### 3. Access Airflow UI

```
http://localhost:8080
```

Login:

```
username: airflow
password: airflow
```

### 4. Run the DAG

* Enable the DAG `brewery_pipeline_dag`
* Trigger manually or wait for the schedule

---

## 🧪 Testing

Run tests with:

Install o pytest: pip install pytest pytest-spark

Execute: pytest tests/test_pipeline.py

```bash
pytest
```

Tests validate:

* Data extraction output
* Basic data integrity
* Non-empty datasets

---

## ⚠️ Error Handling

The pipeline includes:

* API request validation (`raise_for_status`)
* Exception handling (`try/except`)
* Airflow retries (3 attempts with delay)
* Timeout configuration for API calls

---

## 📊 Data Quality Considerations

* Removal of records with missing `country` or `state`
* Schema consistency enforcement
* Partition validation
* Basic volume checks

--- 

## 📡 Monitoring & Alerts

In a production environment, the following would be implemented:

* Airflow alerts (email/Slack) on DAG failures
* Logging and observability (e.g., CloudWatch, ELK)
* Data quality checks (row count thresholds, schema validation)
* SLA monitoring

---

## ⚖️ Design Decisions & Trade-offs

### ✔ Why PyArrow instead of Pandas?

* Lower memory overhead
* Better suited for columnar storage
* More efficient for large-scale data

### ✔ Why Parquet?

* Columnar format optimized for analytics
* Compression support
* Efficient partitioning

### ✔ Why Medallion Architecture?

* Clear separation of concerns
* Improved data quality control
* Scalability for future use cases

---

## 🐳 Containerization

The project uses Docker to ensure:

* Reproducibility
* Environment consistency
* Easy setup

---

## 🚫 Git Best Practices

The repository excludes:

* Virtual environments (`.venv/`)
* IDE configs (`.vscode/`)
* Local data files (`data/`)

---

## 🔮 Future Improvements

* Incremental ingestion
* Schema evolution handling
* Data catalog integration
* CI/CD pipeline
* Cloud deployment (AWS/GCP/Azure)

---

## 📎 API Reference

* Open Brewery DB: https://www.openbrewerydb.org/

---

## 👨‍💻 Author

Developed as part of a data engineering technical assessment.
