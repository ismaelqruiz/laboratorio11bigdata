from __future__ import annotations
import json
from datetime import datetime, timedelta, timezone
import boto3
import requests
from botocore.config import Config
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.amazon.aws.sensors.glue import GlueJobSensor
from airflow.providers.amazon.aws.sensors.athena import AthenaSensor
# =========================================================
# 1. CONFIGURACIÓN GENERAL
# =========================================================
AWS_ENDPOINT = "http://floci:4566"
BUCKET = "ucv-data-platform"
GLUE_JOB = "products-bronze-to-silver"
ATHENA_DATABASE = "products_domain"
API_URL = "https://dummyjson.com/products?limit=0"
# =========================================================
# 2. CLIENTE AWS CONECTADO A FLOCI
# =========================================================

def aws_client(service):

    return boto3.client(
        service,
        endpoint_url=AWS_ENDPOINT,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1",
        config=Config(
            s3={"addressing_style": "path"}
        )
    )
# =========================================================
# 3. INGESTA DE PRODUCTOS EN BRONZE
# =========================================================
def ingest_products(ds, ts_nodash, **kwargs):
    print("Consultando la API de productos...")

    response = requests.get(
        API_URL,
        timeout=30
    )
    response.raise_for_status()

    data = response.json()

    products = data.get("products", [])

    if not products:
        raise ValueError("La API no devolvió productos.")

    print(f"Productos obtenidos: {len(products)}")

    s3_key = (
        f"products/bronze/airflow/"
        f"ingestion_date={ds}/"
        f"products_{ts_nodash}.json"
    )

    s3 = aws_client("s3")

    raw_json = json.dumps(
        data,
        ensure_ascii=False,
        indent=2
    )

    s3.put_object(
        Bucket=BUCKET,
        Key=s3_key,
        Body=raw_json.encode("utf-8"),
        ContentType="application/json"
    )

    print("Ingesta finalizada correctamente.")
    print(f"Bucket: {BUCKET}")
    print(f"Ruta Bronze: s3://{BUCKET}/{s3_key}")
    print(f"Total de productos: {len(products)}")

    return s3_key


# =========================================================
# 4. INICIAR GLUE JOB
# =========================================================

def start_glue_job(**kwargs):

    glue = aws_client("glue")

    response = glue.start_job_run(
        JobName=GLUE_JOB
    )

    job_run_id = response["JobRunId"]

    print(f"Glue Job iniciado: {job_run_id}")

    return job_run_id


# =========================================================
# 5. EJECUTAR CONSULTA ATHENA
# =========================================================

def start_athena_query(ds, **kwargs):

    athena = aws_client("athena")

    query = """
        SELECT
            category,
            product_count,
            avg_price,
            avg_rating
        FROM product_category_summary
        ORDER BY product_count DESC
        LIMIT 10
    """

    response = athena.start_query_execution(
        QueryString=query,
        QueryExecutionContext={
            "Database": ATHENA_DATABASE
        },
        ResultConfiguration={
            "OutputLocation": (
                f"s3://{BUCKET}/"
                f"athena-results/airflow/{ds}/"
            )
        }
    )

    query_id = response["QueryExecutionId"]

    print(f"Consulta Athena iniciada: {query_id}")

    return query_id


# =========================================================
# 6. MOSTRAR RESULTADOS ATHENA
# =========================================================

def show_athena_results(**kwargs):

    ti = kwargs["ti"]

    query_id = ti.xcom_pull(
        task_ids="start_athena_query"
    )

    athena = aws_client("athena")

    response = athena.get_query_results(
        QueryExecutionId=query_id
    )

    rows = response.get("ResultSet", {}).get("Rows", [])

    print("Resultados obtenidos desde Athena:")

    for row in rows:
        values = [
            column.get("VarCharValue", "")
            for column in row.get("Data", [])
        ]

        print(values)


# =========================================================
# 7. CONFIGURACIÓN DEL DAG
# =========================================================

default_args = {
    "owner": "ucv-data-platform",
    "retries": 1,
    "retry_delay": timedelta(seconds=10),
}


with DAG(
    dag_id="products_data_platform_orchestration",
    description="API -> S3 -> Glue -> Athena",
    default_args=default_args,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    tags=["ucv", "data-engineering", "floci"],
) as dag:

    # Ingesta de productos
    ingest_products_task = PythonOperator(
        task_id="ingest_products_to_bronze",
        python_callable=ingest_products,
    )

    # Esperar el archivo en Bronze
    wait_for_bronze = S3KeySensor(
        task_id="wait_for_bronze_file",
        bucket_name=BUCKET,
        bucket_key=(
            "products/bronze/airflow/"
            "ingestion_date={{ ds }}/products_*.json"
        ),
        wildcard_match=True,
        aws_conn_id="aws_floci",
        poke_interval=5,
        timeout=120,
    )

    # Iniciar Glue
    start_glue = PythonOperator(
        task_id="start_glue_job",
        python_callable=start_glue_job,
    )

    # Esperar la finalización de Glue
    wait_for_glue = GlueJobSensor(
        task_id="wait_for_glue_job",
        job_name=GLUE_JOB,
        run_id=(
            "{{ ti.xcom_pull(task_ids='start_glue_job') }}"
        ),
        aws_conn_id="aws_floci",
        poke_interval=3,
        timeout=120,
    )

    # Iniciar consulta Athena
    start_athena = PythonOperator(
        task_id="start_athena_query",
        python_callable=start_athena_query,
    )

    # Esperar resultado de Athena
    wait_for_athena = AthenaSensor(
        task_id="wait_for_athena_query",
        query_execution_id=(
            "{{ ti.xcom_pull(task_ids='start_athena_query') }}"
        ),
        aws_conn_id="aws_floci",
        sleep_time=3,
        timeout=120,
    )

    # Mostrar resultados
    show_results = PythonOperator(
        task_id="show_athena_results",
        python_callable=show_athena_results,
    )

    # Dependencias entre tareas
    (
        ingest_products_task
        >> wait_for_bronze
        >> start_glue
        >> wait_for_glue
        >> start_athena
        >> wait_for_athena
        >> show_results
    )


