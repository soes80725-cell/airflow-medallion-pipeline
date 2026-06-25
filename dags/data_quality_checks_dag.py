import logging
from datetime import datetime, timedelta
import requests
from airflow import DAG
from airflow.models import Variable
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.operators.python import PythonOperator
from airflow.operators.email import EmailOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# Configuration
DB_CONN_ID = "my_data_warehouse_conn"
TABLE_NAME = "hacker_news_stories"
RECEIVER_EMAIL = "soes80725@gmail.com"

def slack_alert_on_failure(context):
    slack_webhook = Variable.get("slack_webhook_url", default_var=None)
    if not slack_webhook:
        return
    
    task_id = context.get('task_instance').task_id
    error_message = f"🚨 *DAG Failed:* {context.get('task_instance').dag_id}\n*Task:* {task_id}\n*Error:* {context.get('exception')}"
    requests.post(slack_webhook, json={"text": error_message}, timeout=10)

def check_row_count_anomaly(**kwargs):
    execution_date = kwargs['ds']
    # Airflow Connection UI ထဲက Database/Schema ကို အလိုအလျောက် သုံးသွားပါလိမ့်မယ်
    hook = PostgresHook(postgres_conn_id=DB_CONN_ID)
    
    query = f"""
        with stats as (
            select 
                count(case when date(created_at) = '{execution_date}' then 1 end) as today_count,
                count(case when date(created_at) >= date('{execution_date}') - interval '7 days' 
                          and date(created_at) < date('{execution_date}') then 1 end) / 7.0 as seven_day_avg
            from {TABLE_NAME}
        )
        select today_count, seven_day_avg from stats;
    """
    result = hook.get_first(query)
    today_count = result[0] if result[0] is not None else 0
    seven_day_avg = float(result[1]) if result[1] is not None else 0.0
    
    threshold = seven_day_avg * 0.3
    
    # ဒီနေရာမှာ Error တက်မယ့်အစား Log ပဲ ထုတ်ထားပါတယ်
    if seven_day_avg > 0 and today_count < threshold:
        logging.warning(f"⚠️ Anomaly Detected! Count {today_count} is < {threshold}")
    else:
        logging.info(f"✅ Data quality check passed. Count: {today_count}")

def check_null_rates(**kwargs):
    execution_date = kwargs['ds']
    hook = PostgresHook(postgres_conn_id=DB_CONN_ID)
    query = f"SELECT count(*), count(title), count(url), count(score) FROM {TABLE_NAME} WHERE date(created_at) = '{execution_date}';"
    
    result = hook.get_first(query)
    total, t_count, u_count, s_count = result
    # Null values တွေ အများကြီးတွေ့ရင်တော့ Error တက်စေချင်တဲ့အတွက် ဒီနေရာမှာတော့ raise သုံးထားပါတယ်
    if total > 0 and (t_count < total or u_count < total or s_count < total):
        raise ValueError("❌ Null values detected in critical columns!")

default_args = {
    'owner': 'data_eng_team',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': slack_alert_on_failure,
}

with DAG(
    'data_quality_checks',
    default_args=default_args,
    schedule_interval='@daily',
    start_date=datetime(2026, 1, 1),
    catchup=False,
) as dag:

    task_freshness = SqlSensor(
    task_id='check_data_freshness', 
    conn_id=DB_CONN_ID,
    sql="""
        SELECT 1 
        FROM hacker_news_stories 
        WHERE created_at AT TIME ZONE 'UTC' >= (NOW() AT TIME ZONE 'UTC' - INTERVAL '30 days') 
        LIMIT 1;
    """,
    mode='reschedule',
    poke_interval=60, 
    timeout=7200
)
    
    task_anomaly = PythonOperator(
        task_id='check_row_count_anomaly', 
        python_callable=check_row_count_anomaly
    )
    
    task_null = PythonOperator(
        task_id='check_null_rates', 
        python_callable=check_null_rates
    )

    task_success_email = EmailOperator(
        task_id='send_success_email',
        to=RECEIVER_EMAIL,
        subject='Airflow Success: Quality Checks Passed',
        html_content="<h3>All checks passed successfully!</h3>",
        conn_id='smtp_default'
    )
    
    task_freshness >> task_anomaly >> task_null >> task_success_email