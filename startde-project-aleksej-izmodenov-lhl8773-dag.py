from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.cncf.kubernetes.sensors.spark_kubernetes import SparkKubernetesSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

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



    job_submit >> job_send >> items_datamart >> [create_unreliable_sellers_report_view, create_brands_report_view]



