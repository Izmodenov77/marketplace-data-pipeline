from datetime import datetime, timedelta
import boto3
from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.cncf.kubernetes.sensors.spark_kubernetes import SparkKubernetesSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

init_table = """
create table if not exists "aleksej-izmodenov-lhl8773".etl_processed_files(
    file_key TEXT PRIMARY KEY,
    etag TEXT,
    last_modified TIMESTAMP,
    processed_at TIMESTAMP DEFAULT NOW(),
    dag_run_id TEXT
);
"""



seller_items = """
DROP EXTERNAL TABLE IF EXISTS "aleksej-izmodenov-lhl8773".seller_items;

CREATE EXTERNAL TABLE "aleksej-izmodenov-lhl8773".seller_items (

    sku_id BIGINT,
    title TEXT,
    category TEXT,
    brand TEXT,
    seller TEXT,
    group_type TEXT,
    country TEXT,
    availability_items_count BIGINT,
    ordered_items_count BIGINT,
    warehouses_count BIGINT,
    item_price BIGINT,
    goods_sold_count BIGINT,
    item_rate FLOAT8,
    days_on_sell BIGINT,
    avg_percent_to_sold BIGINT,
    returned_items_count INTEGER,
    potential_revenue BIGINT,
    total_revenue BIGINT,
    avg_daily_sales FLOAT8,
    days_to_sold FLOAT8,
    item_rate_percent FLOAT8
    
) LOCATION ('pxf://startde-project/aleksej-izmodenov-lhl8773/seller_items?PROFILE=s3:parquet&SERVER=default')
ON ALL FORMAT 'CUSTOM' (FORMATTER='pxfwritable_import') ENCODING 'UTF8';
"""


unreliable_sellers_view = """

create or replace view "aleksej-izmodenov-lhl8773".unreliable_sellers_view as 

select 
    seller,
    sum(availability_items_count)::bigint as total_overload_items_count,
    bool_or(days_on_sell > 100 and availability_items_count > ordered_items_count)::bool as is_unreliable
from "aleksej-izmodenov-lhl8773".seller_items
group by seller;

"""

item_brands_view = """
create or replace view "aleksej-izmodenov-lhl8773".item_brands_view as
select 
    brand,
    group_type,
    country,
    sum(potential_revenue)::FLOAT8 as potential_revenue,
    sum(total_revenue)::FLOAT8 as total_revenue,
    count(*) as items_count
from "aleksej-izmodenov-lhl8773".seller_items
GROUP BY brand, group_type, country;
"""

def detected_new_file(**context) -> bool:
    bucket = "startde-raw"
    prefix = "raw_items/"

    # Подключаемся к S3 напрямую по параметрам со скриншота
    s3_client = boto3.client(
        "s3",
        endpoint_url="https://hb.bizmrg.com",
        region_name="ru-msk",
        aws_access_key_id="r7LX3wSCP5ZK1yXupKEVVG",
        aws_secret_access_key="3UnRR8kC8Tvq7vNXibyjW5XxS38dUwvojkKzZWP5p6Uw",
    )
    response = s3_client.list_objects_v2(Bucket=bucket, Prefix=prefix)

    # Отбираем только реальные файлы (исключаем саму папку raw_items/ с нулевым размером)
    s3_files = [
        obj for obj in response.get("Contents", [])
        if not obj["Key"].endswith("/")
    ]
    if not s3_files:
        return False

    #  Читаем из Greenplum список уже обработанных файлов
    gp_hook = PostgresHook(postgres_conn_id="greenplume_karpov")
    rows = gp_hook.get_records(
        'SELECT file_key, etag, last_modified FROM "aleksej-izmodenov-lhl8773".etl_processed_files;'
    )
    # Превращаем строки из БД в удобный словарь: {file_key: (etag, last_modified_str)}
    processed_map = {
        row[0]: (row[1], row[2].isoformat() if hasattr(row[2], "isoformat") else str(row[2]))
        for row in rows
    }

    # Сравниваем каждый файл из S3 с базой
    new_files_meta = []
    for obj in s3_files:
        key = obj["Key"]
        etag = (obj.get("ETag") or "").strip('"')
        last_mod = obj["LastModified"].replace(tzinfo=None).isoformat()

        prev = processed_map.get(key)
        # Файл подходит, если его ещё нет в БД ИЛИ изменился ETag / время модификации
        if prev is None or prev[0] != etag or prev[1] != last_mod:
            new_files_meta.append({
                "file_key": key,
                "etag": etag,
                "last_modified": last_mod,
            })

    # Если новых или обновлённых файлов нет — останавливаем дальнейшие задачи DAG
    if not new_files_meta:
        return False

    #  Формируем список путей для Spark и кладём всё в XCom
    s3a_paths = [f"s3a://{bucket}/{item['file_key']}" for item in new_files_meta]
    ti = context["ti"]
    ti.xcom_push(key="new_files_meta", value=new_files_meta)
    ti.xcom_push(key="input_paths_str", value=",".join(s3a_paths))

    return True



def mark_files_processed(**context) -> None:
    ti = context["ti"]
    run_id = context["run_id"]
    files_meta = ti.xcom_pull(task_ids="detect_new_files", key="new_files_meta") or []

    if not files_meta:
        return

    gp_hook = PostgresHook(postgres_conn_id="greenplume_karpov")
    upsert_sql = """
        INSERT INTO "aleksej-izmodenov-lhl8773".etl_processed_files (
            file_key, etag, last_modified, dag_run_id
        )
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (file_key) DO UPDATE SET
            etag = EXCLUDED.etag,
            last_modified = EXCLUDED.last_modified,
            processed_at = NOW(),
            dag_run_id = EXCLUDED.dag_run_id;
    """

    for item in files_meta:
        gp_hook.run(
            upsert_sql,
            parameters=(
                item["file_key"],
                item["etag"],
                item["last_modified"],
                run_id,
            ),
        )



default_args = {
    'owner': 'aleksej-izmodenov-lhl8773',
    'retries':3,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='startde-project-aleksej-izmodenov-lhl8773-dag',
    default_args=default_args,
    schedule_interval = None,
    start_date=datetime(2021, 1, 1),
    catchup=False,


) as dag:

    job_submit = SparkKubernetesOperator(
        task_id='job_submit',
        kubernetes_conn_id='kubernetes_karpov',
        application_file = 'items-spark-job.yaml',
        api_group='sparkoperator.k8s.io',
        api_version='v1beta2',
        watch = False,
        do_xcom_push=True,
    )


    job_send = SparkKubernetesSensor(
        task_id='job_sensor',
        application_name='spark-job-aleksej-izmodenov-lhl8773-items',
        kubernetes_conn_id='kubernetes_karpov',
        attach_log=True,
        api_version='v1beta2',
        api_group='sparkoperator.k8s.io',
        poke_interval=10,
    )


    items_datamart = SQLExecuteQueryOperator(
        task_id='items_datamart',
        conn_id='greenplume_karpov',
        sql=seller_items,
    )

    create_unreliable_sellers_report_view = SQLExecuteQueryOperator(
        task_id='create_unreliable_sellers_report_view',
        conn_id='greenplume_karpov',
        sql = unreliable_sellers_view,
    )

    create_brands_report_view = SQLExecuteQueryOperator(
        task_id='create_brands_report_view',
        conn_id='greenplume_karpov',
        sql = item_brands_view,
    )

    init =SQLExecuteQueryOperator(
        task_id='init_table',
        conn_id='greenplume_karpov',
        sql = init_table,
    )

    detect_new = ShortCircuitOperator(
        task_id="detect_new_files",
        python_callable=detected_new_file,
    )

    mark_processed = PythonOperator(
        task_id="mark_files_processed",
        python_callable=mark_files_processed,
    )

    (
            init
            >> detect_new
            >> job_submit
            >> job_send
            >> items_datamart
            >> [create_unreliable_sellers_report_view, create_brands_report_view]
            >> mark_processed
    )



