from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from datetime import datetime, timedelta

# 1. Configurações padrão para todas as tarefas
default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2026, 3, 28),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# 2. Definição da DAG
with DAG(
    'brewery_spark_pipeline',
    default_args=default_args,
    description='Pipeline de dados Open Brewery DB: Bronze -> Silver -> Gold',
    schedule_interval='@daily',
    catchup=False,
    tags=['spark', 'brewery', 'test_tecnico']
) as dag:

    # Task 1: Extração da API (Camada Bronze)
    # Gera o arquivo JSON bruto
    extract_task = SparkSubmitOperator(
        task_id='extract_bronze',
        application='/opt/airflow/src/extract.py',
        conn_id='spark_default',
        verbose=True
    )

    # Task 2: Limpeza e Transformação (Camada Silver)
    # Filtra dados e salva em Parquet particionado
    transform_task = SparkSubmitOperator(
        task_id='transform_silver',
        application='/opt/airflow/src/transform.py',
        conn_id='spark_default',
        verbose=True
    )

    # Task 3: Agregação e Negócio (Camada Gold)
    # Gera os KPIs finais para análise
    aggregate_task = SparkSubmitOperator(
        task_id='aggregate_gold',
        application='/opt/airflow/src/aggregate.py',
        conn_id='spark_default',
        verbose=True
    )

    # 3. Definição do Fluxo de Dependência (Workflow)
    # O operador >> garante que uma tarefa só comece após a anterior terminar com sucesso
    extract_task >> transform_task >> aggregate_task