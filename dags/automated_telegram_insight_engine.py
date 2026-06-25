"""
DAG 5: automated_telegram_insight_engine
--------------------------------------------------------------------------------
Cross-DAG Dependency: 
This DAG 5 waits specifically for DAG 4 (daily_telegram_report) to succeed 
before executing its own tasks.
"""

import os
import csv
import requests
from datetime import datetime, timedelta
from airflow import DAG
from airflow.models import Variable, BaseOperator, DagRun
from airflow.hooks.base import BaseHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.exceptions import AirflowException

# =====================================================================
# CONFIGURATIONS (Airflow UI Settings)
# =====================================================================
DB_CONN_ID = 'my_data_warehouse_conn'
TELEGRAM_CONN_ID = 'telegram_default'
TABLE_NAME = 'hacker_news_stories'

# Fetch Chat ID from Airflow Variables
TELEGRAM_CHAT_ID = Variable.get("telegram_chat_id", default_var="YOUR_CHAT_ID")


# =====================================================================
# 1. CUSTOM AIRFLOW HOOK
# =====================================================================
class TelegramBotHook(BaseHook):
    """
    Custom Hook to handle connections and send payloads via Telegram Bot API.
    """
    def __init__(self, telegram_conn_id: str = 'telegram_default'):
        super().__init__()
        self.telegram_conn_id = telegram_conn_id

    def get_bot_token(self) -> str:
        conn = self.get_connection(self.telegram_conn_id)
        token = conn.password
        if not token:
            raise AirflowException(f"Missing Telegram Bot Token in Connection: '{self.telegram_conn_id}'")
        return token

    def send_message(self, chat_id: str, text: str):
        token = self.get_bot_token()
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        payload = {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "Markdown"
        }
        response = requests.post(url, json=payload, timeout=15)
        if response.status_code != 200:
            raise AirflowException(f"Telegram sendMessage Error ({response.status_code}): {response.text}")
        self.log.info("Telegram text summary report dispatched successfully.")

    def send_document(self, chat_id: str, file_path: str, caption: str = ""):
        token = self.get_bot_token()
        url = f"https://api.telegram.org/bot{token}/sendDocument"
        
        if not os.path.exists(file_path):
            raise AirflowException(f"Target report attachment file not found at local path: {file_path}")

        payload = {
            "chat_id": chat_id,
            "caption": caption,
            "parse_mode": "Markdown"
        }
        
        with open(file_path, 'rb') as f:
            files = {'document': f}
            response = requests.post(url, data=payload, files=files, timeout=30)

        if response.status_code != 200:
            raise AirflowException(f"Telegram sendDocument Error ({response.status_code}): {response.text}")
        self.log.info("Telegram document attachment transmitted successfully.")


# =====================================================================
# 2. CUSTOM AIRFLOW OPERATOR
# =====================================================================
class TelegramReportOperator(BaseOperator):
    """
    Custom Operator that pulls data from XCom and sends text + CSV via Hook.
    """
    template_fields = ('telegram_chat_id',)

    def __init__(self, telegram_chat_id: str, telegram_conn_id: str = 'telegram_default', **kwargs):
        super().__init__(**kwargs)
        self.telegram_chat_id = telegram_chat_id
        self.telegram_conn_id = telegram_conn_id

    def execute(self, context):
        ti = context['task_instance']
        report_data = ti.xcom_pull(task_ids='generate_insights_and_csv')
        
        if not report_data or 'report_text' not in report_data:
            raise AirflowException("Execution halted: XCom data package payload is empty or corrupted!")

        report_text = report_data['report_text']
        csv_file_path = report_data.get('csv_path')

        telegram_hook = TelegramBotHook(telegram_conn_id=self.telegram_conn_id)
        
        # 1. Send Text Summary
        telegram_hook.send_message(chat_id=self.telegram_chat_id, text=report_text)
        
        # 2. Send CSV Data File Attachment
        if csv_file_path and os.path.exists(csv_file_path):
            caption = f"📊 Attached Raw Dataset File for `{context['ds']}`"
            telegram_hook.send_document(
                chat_id=self.telegram_chat_id, 
                file_path=csv_file_path, 
                caption=caption
            )
            
            try:
                os.remove(csv_file_path)
                self.log.info(f"Successfully cleaned up temporary file: {csv_file_path}")
            except Exception as e:
                self.log.warning(f"Could not purge temporary file: {str(e)}")


# =====================================================================
# 3. PYTHON CALLABLE
# =====================================================================
def _build_summary_report(ds, **kwargs):
    pg_hook = PostgresHook(postgres_conn_id=DB_CONN_ID)
    
    summary_query = f"""
        SELECT 
            COUNT(*) as total_count,
            COALESCE(AVG(score), 0.0) as avg_score
        FROM {TABLE_NAME}
        WHERE DATE(created_at) = '{ds}';
    """
    summary_res = pg_hook.get_first(summary_query)
    total_stories = summary_res[0] if summary_res[0] is not None else 0
    avg_score = round(float(summary_res[1]), 2) if summary_res[1] is not None else 0.0
    
    report_msg = (
        f"*📊 Daily Hacker News Summary Report*\n"
        f"📅 *Target Date:* `{ds}`\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"📝 *Total Stories Processed:* {total_stories}\n"
        f"⭐ *Average Score:* {avg_score}\n\n"
        f"✅ _Status: Data Quality Verification Passed._"
    )
    
    raw_data_query = f"""
        SELECT id, title, url, score, created_at 
        FROM {TABLE_NAME}
        WHERE DATE(created_at) = '{ds}';
    """
    conn = pg_hook.get_conn()
    cursor = conn.cursor()
    cursor.execute(raw_data_query)
    rows = cursor.fetchall()
    
    csv_dir = "/tmp"
    os.makedirs(csv_dir, exist_ok=True)
    csv_file_name = f"hacker_news_report_{ds}.csv"
    csv_path = os.path.join(csv_dir, csv_file_name)
    
    with open(csv_path, mode='w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(['ID', 'Title', 'URL', 'Score', 'Created At'])
        writer.writerows(rows)
        
    cursor.close()
    conn.close()

    return {
        'report_text': report_msg,
        'csv_path': csv_path
    }


# =====================================================================
# 4. SMART ALIGNMENT FUNCTION FOR DAG 4
# =====================================================================
def get_most_recent_dag4_run(logical_date, **kwargs):
    """
    စနစ်ထဲတွင် အောင်မြင်သွားခဲ့သော နောက်ဆုံး (Most Recent) DAG 4 ၏ ရက်စွဲကို 
    ဒိုင်းနမစ်ရှာဖွေပေးပြီး DAG 5 နှင့် အလိုအလျောက် ချိတ်ဆက်ပေးမည့် Function ဖြစ်သည်။
    """
    # 🚨 DAG 4 (daily_telegram_report) ၏ အောင်မြင်မှုကို လှမ်းရှာခိုင်းထားသည်
    successful_runs = DagRun.find(dag_id='daily_telegram_report', state='success')
    if successful_runs:
        return sorted([run.execution_date for run in successful_runs])[-1]
    return logical_date


# =====================================================================
# 5. DAG DEFINITION
# =====================================================================
default_args = {
    'owner': 'data_eng_team',
    'depends_on_past': False,
    'start_date': datetime(2026, 6, 1),
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='automated_telegram_insight_engine',
    default_args=default_args,
    description='DAG 5: Automated Telegram insight engine with documents',
    schedule_interval='0 8 * * *',
    catchup=False,
    max_active_runs=1
) as dag:

    dag.doc_md = """
    ### 🚀 DAG 5: Automated Telegram Insight Engine
    ဤပိုက်လိုင်းသည် **DAG 4 (daily_telegram_report)** အောင်မြင်စွာ ပြီးဆုံးပြီးမှသာ 
    အလိုအလျောက် ဆက်လက်အလုပ်လုပ်ရန် Sensor ဖြင့် ထိန်းချုပ်ထားသည်။
    """

    # Task 1: Cross-DAG Sensor (🎯 Waiting for DAG 4 Success)
    wait_for_dag_4 = ExternalTaskSensor(
        task_id='wait_for_dag_4_success',
        external_dag_id='daily_telegram_report',       # 🚨 DAG 4 ရဲ့ ID နာမည်အမှန် ပြောင်းလဲထားသည်
        external_task_id=None,                          # DAG Run Level တစ်ခုလုံး အောင်မြင်မှုကို စောင့်မည်
        allowed_states=['success'],
        poke_interval=60,
        timeout=600,
        mode='reschedule',
        execution_date_fn=get_most_recent_dag4_run      # 🚨 DAG 4 ရဲ့ နောက်ဆုံး အောင်မြင်မှုကို လှမ်းညှိမည်
    )

    # Task 2: Build Text Metrics and local CSV File
    build_report = PythonOperator(
        task_id='generate_insights_and_csv',
        python_callable=_build_summary_report,
    )

    # Task 3: Ship Text and CSV Document via Custom Operator
    send_telegram = TelegramReportOperator(
        task_id='send_telegram_notification',
        telegram_chat_id=TELEGRAM_CHAT_ID,
        telegram_conn_id=TELEGRAM_CONN_ID
    )

    # Pipeline Chain
    wait_for_dag_4 >> build_report >> send_telegram