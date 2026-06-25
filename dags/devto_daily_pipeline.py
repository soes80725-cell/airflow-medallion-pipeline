from datetime import datetime, timedelta
import logging
import requests
import time
from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator

REQUIRED_TAGS = ["python", "javascript", "webdev", "beginners", "tutorial", "aws", "devops", "react"]
TARGET_ARTICLE_COUNT = 500
API_URL = "https://dev.to/api/articles"

def fetch_devto_data(**kwargs):
    api_key = Variable.get("devto_api_key", default_var=None)
    headers = {"api-key": api_key} if api_key else {}
    all_articles = {}
    page = 1
    per_page = 100

    while len(all_articles) < TARGET_ARTICLE_COUNT:
        logging.info(f"Fetching page {page}. Unique gathered: {len(all_articles)}")
        
        # 1. Global Fetch
        try:
            res = requests.get(API_URL, headers=headers, params={"page": page, "per_page": per_page}, timeout=10)
            if res.status_code == 200:
                for a in res.json(): all_articles[a["id"]] = a
        except Exception as e:
            logging.error(f"Global fetch error: {e}")

        # 2. Required Tags Fetch
        for tag in REQUIRED_TAGS:
            if len(all_articles) >= TARGET_ARTICLE_COUNT: break
            try:
                res = requests.get(API_URL, headers=headers, params={"page": page, "per_page": per_page, "tag": tag}, timeout=10)
                if res.status_code == 200:
                    for a in res.json(): all_articles[a["id"]] = a
            except Exception as e:
                logging.error(f"Tag {tag} fetch error: {e}")

        if page > 15: break
        page += 1
        time.sleep(0.5)

    final_list = list(all_articles.values())
    kwargs["ti"].xcom_push(key="article_count", value=len(final_list))
    return f"Processed {len(final_list)} unique articles."

default_args = {
    "owner": "data_eng",
    "start_date": datetime(2026, 1, 1),
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="devto_daily_pipeline",
    default_args=default_args,
    description="Fetches top posts and 8 tags daily, paginating to 500+ records",
    schedule_interval="0 1 * * *", 
    catchup=False,
    tags=["devto", "api"],
) as dag:

    fetch_task = PythonOperator(
        task_id="fetch_devto_articles",
        python_callable=fetch_devto_data,
        provide_context=True,
    )