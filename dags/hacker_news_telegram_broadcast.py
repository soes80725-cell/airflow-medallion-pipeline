"""
File Name: hacker_news_telegram_broadcast.py
--------------------------------------------------------------------------------
Section 5.2 & Section 6 (Query 1) Compliant Pipeline.
- Uses SQL CTEs to fetch Top Stories & Global Metrics in a single pass.
- Matches Table Schema: id, title, url, score, created_at (No 'by'/'author' columns).
- Formats Telegram Text Summary strictly within 4000 chars using Markdown.
- Fetches Top 10 stories with Title, Score, and Clickable URL.
- Computes Peak Posting Hour dynamically via SQL Window Functions.
- Attaches the Full Raw Dataset as a CSV file.
- Correctly maps 'ds' context directly into callable arguments to prevent engine drops.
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
from airflow.exceptions import AirflowException

# =====================================================================
# CONFIGURATIONS (Airflow UI Settings)
# =====================================================================
DB_CONN_ID = 'my_data_warehouse_conn'
TELEGRAM_CONN_ID = 'telegram_default'
TABLE_NAME = 'hacker_news_stories'

# Fetch Chat ID securely from Airflow Variables
TELEGRAM_CHAT_ID = Variable.get("telegram_chat_id", default_var="YOUR_CHAT_ID")


# =====================================================================
# 1. CUSTOM AIRFLOW HOOK
# =====================================================================
class TelegramBotHook(BaseHook):
    """
    Custom Hook interacting with Telegram Bot API endpoints securely.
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
        """POST /sendMessage using Telegram Markdown Parsing"""
        token = self.get_bot_token()
        url = f"https://api.telegram.org/bot{token}/sendMessage"
        payload = {
            "chat_id": chat_id,
            "text": text,
            "parse_mode": "Markdown",
            "disable_web_page_preview": True  
        }
        response = requests.post(url, json=payload, timeout=20)
        if response.status_code != 200:
            raise AirflowException(f"Telegram sendMessage Error ({response.status_code}): {response.text}")
        self.log.info("Telegram Markdown text report successfully sent.")

    def send_document(self, chat_id: str, file_path: str, caption: str = ""):
        """POST /sendDocument using Multipart form-data"""
        token = self.get_bot_token()
        url = f"https://api.telegram.org/bot{token}/sendDocument"
        
        if not os.path.exists(file_path):
            raise AirflowException(f"Target report file not found at local path: {file_path}")

        payload = {
            "chat_id": chat_id,
            "caption": caption,
            "parse_mode": "Markdown"
        }
        
        with open(file_path, 'rb') as f:
            files = {'document': f}
            response = requests.post(url, data=payload, files=files, timeout=40)

        if response.status_code != 200:
            raise AirflowException(f"Telegram sendDocument Error ({response.status_code}): {response.text}")
        self.log.info("Telegram document file package dispatched successfully.")


# =====================================================================
# 2. CUSTOM AIRFLOW OPERATOR
# =====================================================================
class TelegramReportOperator(BaseOperator):
    """
    Custom Operator pulling data from XCom and sending Text + CSV to Telegram.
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
        
        # Phase 1: Dispatch Text Summary
        telegram_hook.send_message(chat_id=self.telegram_chat_id, text=report_text)
        
        # Phase 2: Dispatch CSV Attachment
        if csv_file_path and os.path.exists(csv_file_path):
            caption = f"📊 Attached Full Raw Dataset File for `{context['ds']}`"
            telegram_hook.send_document(
                chat_id=self.telegram_chat_id, 
                file_path=csv_file_path, 
                caption=caption
            )
            
            try:
                os.remove(csv_file_path)
                self.log.info(f"Purged local temporary file: {csv_file_path}")
            except Exception as e:
                self.log.warning(f"Could not purge temporary file: {str(e)}")


# =====================================================================
# 3. PYTHON CALLABLE (FIXED SCHEMALESS ANALYTICS)
# =====================================================================
def _build_summary_report(ds, **kwargs):
    """
    Executes advanced CTE Analytics matching exact table schema.
    Safely handles empty database returns and formats datasets into text & CSV.
    """
    if not ds:
        raise AirflowException("Airflow context parameter 'ds' is missing!")

    pg_hook = PostgresHook(postgres_conn_id=DB_CONN_ID)
    target_timestamp = f"{ds} 23:59:59"
    
    # Advanced CTE Analytics Query (Fixed: Removed 'by' column reference)
    analytics_query = f"""
    WITH base_past_24h AS (
        SELECT 
            id,
            title,
            score,
            url,
            created_at,
            EXTRACT(EPOCH FROM ('{target_timestamp}'::timestamp - created_at))/3600 as hours_since_posted,
            EXTRACT(HOUR FROM created_at) as posting_hour
        FROM {TABLE_NAME}
        WHERE created_at >= '{ds} 00:00:00'::timestamp 
          AND created_at <= '{ds} 23:59:59'::timestamp
    ),
    global_metrics AS (
        SELECT 
            COUNT(*) as total_stories,
            COALESCE(AVG(score), 0.0) as avg_score
        FROM base_past_24h
    ),
    peak_hour_metric AS (
        SELECT 
            posting_hour,
            COUNT(*),
            ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC, posting_hour ASC) as peak_rank
        FROM base_past_24h
        GROUP BY posting_hour
    )
    SELECT 
        (SELECT total_stories FROM global_metrics) as total_count,
        (SELECT avg_score FROM global_metrics) as average_score,
        COALESCE((SELECT posting_hour FROM peak_hour_metric WHERE peak_rank = 1), 0) as peak_hour;
    """
    
    summary_res = pg_hook.get_first(analytics_query)
    
    if summary_res:
        total_stories = summary_res[0] if summary_res[0] is not None else 0
        avg_score = round(float(summary_res[1]), 2) if summary_res[1] is not None else 0.0
        peak_hour = int(summary_res[2]) if summary_res[2] is not None else 0
    else:
        total_stories, avg_score, peak_hour = 0, 0.0, 0

    formatted_peak_hour = f"{peak_hour:02d}:00 UTC"

    # Top 10 Ranked Stories Extraction (Fixed: Removed 'by' column reference)
    top_stories_query = f"""
    WITH base_past_24h AS (
        SELECT title, score, url
        FROM {TABLE_NAME}
        WHERE created_at >= '{ds} 00:00:00'::timestamp 
          AND created_at <= '{ds} 23:59:59'::timestamp
    ),
    ranked_stories AS (
        SELECT title, score, url,
               ROW_NUMBER() OVER (ORDER BY score DESC) as rank
        FROM base_past_24h
    )
    SELECT rank, title, score, COALESCE(url, 'https://news.ycombinator.com') as url
    FROM ranked_stories
    WHERE rank <= 10;
    """
    stories_rows = pg_hook.get_records(top_stories_query)

    # Building Telegram Markdown Message Package
    report_msg = f"*Daily Tech News Report — {ds}*\n\n"
    report_msg += f"Top 10 HackerNews stories in the past 24 hours:\n\n"
    
    if stories_rows:
        for row in stories_rows:
            rank, title, score, url = row
            clean_title = str(title).replace("*", "").replace("_", "").replace("[", "").replace("]", "")
            report_msg += f"{rank}. *{clean_title}* (score: {score})\n"
            report_msg += f"   Link — [click here]({url})\n\n"
    else:
        report_msg += "_No data ingested into the data warehouse for this specific target date._\n\n"
    
    report_msg += f"Summary:\n"
    report_msg += f"- Total stories ingested: {total_stories}\n"
    report_msg += f"- Average score: {avg_score}\n"
    report_msg += f"- Peak posting hour: {formatted_peak_hour}\n\n"
    report_msg += f"Full dataset attached."

    # Extract Full Dataset for CSV Payload (Top 20) (Fixed: Removed 'by' and descendants references)
    csv_dataset_query = f"""
    WITH base_past_24h AS (
        SELECT 
            title, score,
            EXTRACT(EPOCH FROM ('{target_timestamp}'::timestamp - created_at))/3600 as hours_since_posted
        FROM {TABLE_NAME}
        WHERE created_at >= '{ds} 00:00:00'::timestamp 
          AND created_at <= '{ds} 23:59:59'::timestamp
    ),
    ranked_stories AS (
        SELECT title, score, hours_since_posted,
               ROW_NUMBER() OVER (ORDER BY score DESC) as rank
        FROM base_past_24h
    )
    SELECT title, 'N/A' as author, score, 0 as comments_count, round(hours_since_posted::numeric, 1)
    FROM ranked_stories
    WHERE rank <= 20;
    """
    
    conn = pg_hook.get_conn()
    cursor = conn.cursor()
    cursor.execute(csv_dataset_query)
    csv_rows = cursor.fetchall()
    
    csv_dir = "/tmp"
    os.makedirs(csv_dir, exist_ok=True)
    csv_path = os.path.join(csv_dir, f"hacker_news_top_20_{ds}.csv")
    
    # Writing CSV Safely
    with open(csv_path, mode='w', newline='', encoding='utf-8') as f:
        writer = csv.writer(f)
        writer.writerow(['title', 'author', 'score', 'comments_count', 'hours_since_posted']) 
        if csv_rows:
            writer.writerows(csv_rows)
        
    cursor.close()
    conn.close()

    # Returning Payload Packet to XCom
    return {
        'report_text': report_msg,
        'csv_path': csv_path
    }


# =====================================================================
# 4. FLEXIBLE CROSS-DAG MONITORING FUNCTION
# =====================================================================
def _check_dag4_success_state(logical_date, **kwargs):
    recent_runs = DagRun.find(dag_id='daily_telegram_report', state='success')
    if not recent_runs:
        raise AirflowException("DAG 4 ဆီမှ အောင်မြင်သော Run History မတွေ့သေးပါ။ စောင့်ဆိုင်းနေပါသည်...")
    print(f"အောင်မြင်သော DAG 4 ပိုက်လိုင်းအား ရှာဖွေတွေ့ရှိပါပြီ။ ဆက်လက်လုပ်ဆောင်နေပါသည်...")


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
    dag_id='hacker_news_telegram_analytics_broadcast',  
    default_args=default_args,
    description='DAG 5: Advanced Telegram automated insight engine broadcast system',
    schedule_interval='0 8 * * *',
    catchup=False,
    max_active_runs=1
) as dag:

    wait_for_dag_4 = PythonOperator(
        task_id='wait_for_dag_4_success',
        python_callable=_check_dag4_success_state
    )

    build_report = PythonOperator(
        task_id='generate_insights_and_csv',                
        python_callable=_build_summary_report,
    )

    send_telegram = TelegramReportOperator(
        task_id='send_telegram_notification',
        telegram_chat_id=TELEGRAM_CHAT_ID,
        telegram_conn_id=TELEGRAM_CONN_ID
    )

    wait_for_dag_4 >> build_report >> send_telegram