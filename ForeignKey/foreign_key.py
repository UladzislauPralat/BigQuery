from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy_operator import DummyOperator
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.operators.python_operator import BranchPythonOperator, PythonOperator
from airflow.utils.edgemodifier import Label
from airflow.utils.trigger_rule import TriggerRule
from sm_utils import sm_send_email
import logging
import json

default_args = {
    'depends_on_past': False,
    'start_date': datetime(2025, 5, 9),
    'retries': 0
}

def new_foreign_key(**kwargs):

    try:
        hook = BigQueryHook(
            gcp_conn_id="bigquery_default",  # Replace with your BigQuery connection ID
            use_legacy_sql=False )
        client = hook.get_client()
        sql = f"""SELECT Table, AddConstraint, AddConstraintDDL
                  FROM CORTEX_S4_CDC.ForeignKey
                  WHERE AddConstraintDDL IS NOT NULL;"""
        logging.info(sql)
        query_job = client.query(sql)
        foreign_keys = query_job.result()  # Wait for the job to complete.
        foreign_keys = list(foreign_keys)
        if len(foreign_keys) > 0:
            logging.info(f"{len(foreign_keys)} table(s) to be altered with new foreign keys:") 
            for index, foreign_key in enumerate(foreign_keys, start=1):
                table_name = foreign_key[0]
                add_contraint = foreign_key[1]
                logging.info(f"{index}. {table_name}: {add_contraint}")

            foreign_keys = [tuple(foreign_key) for foreign_key in foreign_keys] 
            kwargs['ti'].xcom_push(key='foreign_keys', value=json.dumps(foreign_keys))   
            return 'create_foreign_key'
        else:
            logging.info(f"All foreign keys are up to date. No tables need to be altered") 
            return 'end'
    except:    
        raise Exception(f"Failed to retrieve new constraints")    

def create_foreign_key(**kwargs):

    foreign_keys = kwargs['ti'].xcom_pull(task_ids='new_foreign_key', key='foreign_keys')
    foreign_keys = json.loads(foreign_keys)
    foreign_keys = [list(foreign_key) for foreign_key in foreign_keys]
    hook = BigQueryHook(
        gcp_conn_id="bigquery_default",  # Replace with your BigQuery connection ID
        use_legacy_sql=False )
    client = hook.get_client()
    for index, foreign_key in enumerate(foreign_keys, start=1):
        try:
            table = foreign_key[0]
            sql = foreign_key[2]
            query_job = client.query(sql)
            results = query_job.result()  # Wait for the job to complete.
            logging.info(f"{index}. table {table} is altered:")
            logging.info(f"{sql}")
        except:
            logging.info(f"Failure to alter table {table}:")
            logging.info(f"{sql}")
            to = ["support@yourcompany.com"]
            subject = f"Failure to alter table {table}"
            html_content = f"""
            <p>Failure to alter table {table}:</p>
            <p>{sql}</p>
            <p>DAG Run Id: {kwargs['run_id']}.</p>
            """
            sm_send_email(to, subject, html_content, **kwargs)

with DAG('foreign_key',
         default_args=default_args,
         catchup=False,
         tags=["Cortex_S4_CDC"],
         schedule_interval='@monthly') as dag:

    start = DummyOperator(task_id='start')

    new_foreign_key = BranchPythonOperator(
        task_id='new_foreign_key',
        python_callable=new_foreign_key,
        provide_context=True
    )

    create_foreign_key = PythonOperator(
        task_id='create_foreign_key',
        python_callable=create_foreign_key,
        provide_context=True
    )

    end = DummyOperator(task_id="end", trigger_rule = TriggerRule.NONE_FAILED)

    start >> new_foreign_key
    new_foreign_key >> Label("yes") >> create_foreign_key >> end
    new_foreign_key >> Label("no") >> end