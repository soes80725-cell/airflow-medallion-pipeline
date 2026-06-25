import os
import pandas as pd
import requests
from datetime import datetime, timedelta
from airflow import DAG
from airflow.models import Variable, BaseOperator
from airflow.hooks.base import BaseHook
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.operators.python import PythonOperator
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# =====================================================================
# CONFIGURATIONS
# =====================================================================
DB_CONN_ID = 'my_data_warehouse_conn'
TELEGRAM_CONN_ID = 'telegram_default'
HN_TABLE = 'hacker_news_stories'
DEVTO_TABLE = 'dev_to_articles'
TELEGRAM_CHAT_ID = Variable.get("telegram_chat_id", default_var="YOUR_CHAT_ID")

# =====================================================================
# CUSTOM OPERATOR & HOOK
# =====================================================================
class TelegramBotHook(BaseHook):
    def __init__(self, telegram_conn_id='telegram_default'):
        super().__init__()
        self.telegram_conn_id = telegram_conn_id

    def _get_session(self):
        """Creates a session with retry logic for connection errors."""
        session = requests.Session()
        # Retry on connection errors (like 111 Connection Refused)
        retries = Retry(
            total=5, 
            backoff_factor=2, # Wait 2s, 4s, 8s, 16s, 32s
            status_forcelist=[500, 502, 503, 504],
            allowed_methods=["POST"]
        )
        session.mount('https://', HTTPAdapter(max_retries=retries))
        return session

    def send_document(self, chat_id, file_path, caption):
        conn = self.get_connection(self.telegram_conn_id)
        token = conn.password
        url = f"https://api.telegram.org/bot{token}/sendDocument"
        
        with open(file_path, 'rb') as f:
            # Use the session to handle the connection more robustly
            with self._get_session() as session:
                response = session.post(
                    url, 
                    data={"chat_id": chat_id, "caption": caption}, 
                    files={'document': f},
                    timeout=60 # Add a timeout
                )
                response.raise_for_status()

class TelegramReportOperator(BaseOperator):
    def execute(self, context):
        # 1. Dry Run Check
        dry_run = Variable.get("telegram_dry_run", default_var="false").lower() == "true"
        ti = context['task_instance']
        data = ti.xcom_pull(task_ids='generate_consolidated_report')
        file_path = data['file_path']
        caption = f"📊 Daily Consolidated Report for {context['ds']}"

        # Truncate caption if > 4000 chars
        if len(caption) > 4000:
            caption = caption[:3997] + "..."

        if dry_run:
            self.log.info(f"DRY RUN: Would have sent {file_path} to {TELEGRAM_CHAT_ID}")
            return

        # 2. Sending with Retries and Cleanup
        hook = TelegramBotHook()
        try:
            hook.send_document(TELEGRAM_CHAT_ID, file_path, caption)
        finally:
            # 3. Cleanup temporary file
            if os.path.exists(file_path):
                os.remove(file_path)
                self.log.info(f"Cleaned up file: {file_path}")

# =====================================================================
# ANALYTICS LOGIC (ပြင်ဆင်ပြီး - လက်ရှိ DB Column များနှင့် ကိုက်ညီရန်)
# =====================================================================
def _build_consolidated_report(ds, **kwargs):
    pg_hook = PostgresHook(postgres_conn_id=DB_CONN_ID)
    
    # q1: "by" နှင့် "descendants" ကို ဖြုတ်ထားသည်
    q1 = f"SELECT title, score, url, created_at as posted_at FROM {HN_TABLE} WHERE DATE(created_at) = '{ds}' ORDER BY score DESC;"
    df1 = pg_hook.get_pandas_df(q1)
    
    # q2: ပုံမှန်အတိုင်း ထားနိုင်သည်
    q2 = f"SELECT split_part(url, '/', 3) as domain, COUNT(*) as share_count, SUM(score) as total_score FROM {HN_TABLE} WHERE DATE(created_at) = '{ds}' AND url IS NOT NULL GROUP BY domain ORDER BY total_score DESC LIMIT 20;"
    df2 = pg_hook.get_pandas_df(q2)
    
    # q3: Dev.to အတွက် ပုံမှန်အတိုင်း ထားနိုင်သည်
    q3 = f"SELECT title, tags, reactions, comments FROM {DEVTO_TABLE} WHERE DATE(created_at) = '{ds}' ORDER BY reactions DESC LIMIT 20;"
    try: 
        df3 = pg_hook.get_pandas_df(q3)
    except: 
        df3 = pd.DataFrame(columns=['title', 'tags', 'reactions', 'comments'])
    
    # q4: COUNT(DISTINCT "by") နှင့် AVG(descendants) နေရာများကို ဖယ်ရှားပြင်ဆင်ထားသည်
    q4 = f"SELECT COUNT(*) as story_count, ROUND(AVG(score), 2) as avg_score, COUNT(DISTINCT split_part(url, '/', 3)) as unique_domains FROM {HN_TABLE} WHERE DATE(created_at) = '{ds}';"
    df4 = pg_hook.get_pandas_df(q4)

    file_path = f"/tmp/daily_report_{ds}.xlsx"
    with pd.ExcelWriter(file_path, engine='openpyxl') as writer:
        df1.to_excel(writer, sheet_name='Top Stories', index=False)
        df2.to_excel(writer, sheet_name='Trending Domains', index=False)
        df3.to_excel(writer, sheet_name='Top Dev.to Articles', index=False)
        df4.to_excel(writer, sheet_name='Daily Summary Metrics', index=False)
        
    return {'file_path': file_path}

# =====================================================================
# DAG DEFINITION
# =====================================================================
with DAG(
    'hacker_news_daily_report_v2',
    start_date=datetime(2026, 6, 1),
    schedule_interval='0 8 * * *',
    catchup=False,
    default_args={
        'retries': 3,
        'retry_delay': timedelta(minutes=5),
        'retry_exponential_backoff': True
    }
) as dag:

    build = PythonOperator(task_id='generate_consolidated_report', python_callable=_build_consolidated_report)
    send = TelegramReportOperator(task_id='send_telegram_notification')

    build >> send