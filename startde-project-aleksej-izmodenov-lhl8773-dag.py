from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator
from airflow.providers.cncf.kubernetes.sensors.spark_kubernetes import SparkKubernetesSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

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

    job_submit >> job_send



