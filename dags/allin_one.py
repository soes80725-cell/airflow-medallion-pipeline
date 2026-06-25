import requests
import pandas as pd
import os
from datetime import datetime, timedelta
from airflow import DAG
from airflow.models import Variable, DagRun
from airflow.hooks.base import BaseHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.exceptions import AirflowException

# =====================================================================
# CONFIGURATIONS
# =====================================================================
DB_CONN_ID = 'my_data_warehouse_conn'
TELEGRAM_CONN_ID = 'telegram_default'
TABLE_NAME = 'hacker_news_stories'
DEVTO_TABLE = 'devto_articles'
TELEGRAM_CHAT_ID = Variable.get("telegram_chat_id", default_var="YOUR_CHAT_ID")

# =====================================================================
# 1. CUSTOM AIRFLOW HOOK
# =====================================================================
class TelegramBotHook(BaseHook):
    def __init__(self, telegram_conn_id='telegram_default'):
        super().__init__()
        self.telegram_conn_id = telegram_conn_id

    def send_message(self, chat_id, text):
        conn = self.get_connection(self.telegram_conn_id)
        url = f"https://api.telegram.org/bot{conn.password}/sendMessage"
        payload = {"chat_id": chat_id, "text": text, "parse_mode": "Markdown"}
        response = requests.post(url, json=payload)
        if response.status_code != 200:
            raise AirflowException(f"Telegram API Error: {response.text}")

    def send_document(self, chat_id, file_path):
        conn = self.get_connection(self.telegram_conn_id)
        url = f"https://api.telegram.org/bot{conn.password}/sendDocument"
        with open(file_path, 'rb') as f:
            response = requests.post(url, data={'chat_id': chat_id}, files={'document': f}, timeout=60)
        if response.status_code != 200:
            raise AirflowException(f"Telegram API Error: {response.text}")

# =====================================================================
# 2. PYTHON CALLABLES (Handles empty data using COALESCE)
# =====================================================================
def _build_summary_report(ds, **kwargs):
    pg_hook = PostgresHook(postgres_conn_id=DB_CONN_ID)
    latest_date_query = f"SELECT MAX(created_at::date) FROM {TABLE_NAME}"
    latest_date = pg_hook.get_first(latest_date_query)[0]
    target_date = latest_date if latest_date else ds

    # 💡 COALESCE သုံးပြီး ဒေတာမရှိရင်လည်း 0 ထွက်အောင် စီမံထားပါတယ်
    res = pg_hook.get_first(f"""
        SELECT COUNT(*), COALESCE(AVG(score), 0), COALESCE(AVG(comments_count), 0) 
        FROM {TABLE_NAME} 
        WHERE created_at::date = '{target_date}'
    """)
    total, avg_score, avg_comm = res[0] or 0, round(float(res[1] or 0), 1), round(float(res[2] or 0), 1)
    
    peak = pg_hook.get_first(f"SELECT EXTRACT(HOUR FROM created_at) FROM {TABLE_NAME} WHERE created_at::date = '{target_date}' GROUP BY 1 ORDER BY COUNT(*) DESC LIMIT 1")
    peak_hr = int(peak[0]) if peak else 0

    top10 = pg_hook.get_records(f"SELECT title, author, score, comments_count, url FROM {TABLE_NAME} WHERE created_at::date = '{target_date}' ORDER BY score DESC LIMIT 10")
    
    msg = f"*Daily Tech News Report — {target_date}*\n\nTop Stories in the past 24 hours:\n\n"
    if top10:
        for i, row in enumerate(top10, 1):
            url_str = row[4] if row[4] else "https://news.ycombinator.com"
            msg += f"{i}. [{row[0]}]({url_str}) (score: {row[2]}, comments: {row[3]})\n  by {row[1]}\n\n"
    else:
        msg += "_No stories found for this date._\n\n"
        
    msg += f"Summary:\n- Total stories ingested: {total}\n- Average score: {avg_score}\n- Peak posting hour: {peak_hr:02d}:00 UTC\n\nFull dataset attached."
    
    return msg

def _generate_excel_file(ds, **kwargs):
    pg_hook = PostgresHook(postgres_conn_id=DB_CONN_ID)
    latest_date_res = pg_hook.get_first(f"SELECT MAX(created_at::date) FROM {TABLE_NAME}")
    target_date = latest_date_res[0] if latest_date_res and latest_date_res[0] else ds
    
    file_path = f"/tmp/daily_report_{target_date}.xlsx"
    
    sql_hn = f"SELECT title, author, score, comments_count, url, created_at FROM {TABLE_NAME} WHERE created_at::date = '{target_date}'"
    df_hn = pg_hook.get_pandas_df(sql_hn)
    
    if not df_hn.empty:
        df_hn['domain'] = df_hn['url'].astype(str).str.extract(r'//(.*?)/').fillna('Unknown')
        sql_domains = f"""
            SELECT substring(coalesce(url, '') from '//([^/]+)') as domain, COUNT(*) as share_count, SUM(score) as total_score
            FROM {TABLE_NAME}
            WHERE created_at::date = '{target_date}'
            GROUP BY domain ORDER BY total_score DESC LIMIT 20;
        """
        df_domains = pg_hook.get_pandas_df(sql_domains)
    else:
        df_domains = pd.DataFrame(columns=['domain', 'share_count', 'total_score'])
    
    try:
        sql_devto = f"SELECT title, tags, reactions, comments FROM {DEVTO_TABLE} LIMIT 20;"
        df_devto = pg_hook.get_pandas_df(sql_devto)
    except Exception:
        df_devto = pd.DataFrame(columns=['title', 'tags', 'reactions', 'comments'])
    
    summary = pd.DataFrame({
        'Metric': ['Total Stories', 'Avg Score', 'Avg Comments'],
        'Value': [len(df_hn), df_hn['score'].mean() if not df_hn.empty else 0, df_hn['comments_count'].mean() if not df_hn.empty else 0]
    })
    
    with pd.ExcelWriter(file_path, engine='openpyxl') as writer:
        df_hn.to_excel(writer, sheet_name='Top Stories', index=False)
        df_domains.to_excel(writer, sheet_name='Trending Domains', index=False)
        df_devto.to_excel(writer, sheet_name='Top Dev.to Articles', index=False)
        summary.to_excel(writer, sheet_name='Daily Summary Metrics', index=False)
        
    return file_path

# =====================================================================
# 3. DAG DEFINITION
# =====================================================================
default_args = {
    'owner': 'airflow',
    'retries': 3,
    'retry_delay': timedelta(minutes=2),
}

def get_most_recent_dag3_run(logical_date, **kwargs):
    successful_runs = DagRun.find(dag_id='data_quality_checks', state='success')
    return sorted([run.execution_date for run in successful_runs])[-1] if successful_runs else logical_date

with DAG(
    dag_id='all_in_one_report',
    default_args=default_args,
    schedule_interval='0 8 * * *',
    start_date=datetime(2026, 6, 1),
    catchup=False,
    max_active_runs=1
) as dag:
    
    wait_for_dag_3 = ExternalTaskSensor(
        task_id='wait_for_dag_3_success',
        external_dag_id='data_quality_checks',
        allowed_states=['success'],
        mode='reschedule',
        execution_date_fn=get_most_recent_dag3_run
    )

    report_task = PythonOperator(task_id='build_summary_report', python_callable=_build_summary_report)
    file_task = PythonOperator(task_id='generate_file_task', python_callable=_generate_excel_file)
    
    def send_final_telegram(**kwargs):
        ti = kwargs['ti']
        msg = ti.xcom_pull(task_ids='build_summary_report')
        path = ti.xcom_pull(task_ids='generate_file_task')
        
        hook = TelegramBotHook()
        hook.send_message(TELEGRAM_CHAT_ID, msg)
        
        if path and os.path.exists(path):
            hook.send_document(TELEGRAM_CHAT_ID, path)
            os.remove(path)

    send_task = PythonOperator(task_id='send_telegram_notification', python_callable=send_final_telegram)
    
    wait_for_dag_3 >> [report_task, file_task] >> send_task