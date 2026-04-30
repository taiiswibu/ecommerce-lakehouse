import requests
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

# ==========================================
# 1. CẤU HÌNH  TELEGRAM
# ==========================================
# Gọi mật khẩu từ file telegram_secret.py (file này sẽ không bị đẩy lên Git)
from telegram_secret import TELEGRAM_TOKEN, CHAT_ID

def send_telegram_msg(text):
    """Hàm gửi tin nhắn"""
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    payload = {'chat_id': CHAT_ID, 'text': text, 'parse_mode': 'Markdown'}
    try:
        requests.post(url, json=payload)
    except Exception as e:
        print(f"Lỗi gửi Telegram: {e}")

def on_success_alert(context):
    """Gửi thông báo Telegram khi pipeline chạy thành công"""
    dag_name = context['dag'].dag_id
    text = (
        f"*Pipeline hoàn tất thành công*\n"
        f"DAG: `{dag_name}`\n"
        f"Dữ liệu Lakehouse đã được cập nhật."
    )
    send_telegram_msg(text)

def on_failure_alert(context):
    """Gửi thông báo Telegram khi pipeline thất bại"""
    dag_name = context['dag'].dag_id
    task_name = context['task_instance'].task_id
    text = (
        f"*Pipeline thất bại*\n"
        f"DAG: `{dag_name}`\n"
        f"Task lỗi: `{task_name}`\n"
        f"Vui lòng kiểm tra Airflow để xử lý."
    )
    send_telegram_msg(text)
# ==========================================
# 2. KHỞI TẠO DAG VỚI CẢNH BÁO
# ==========================================
default_args = {
    'owner': 'tai',
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
    'on_failure_callback': on_failure_alert # Nếu bất kỳ task nào lỗi -> Gọi hàm báo động đỏ
}

with DAG(
    dag_id='ecommerce_daily_pipeline',
    default_args=default_args,
    start_date=datetime(2026, 4, 29),
    schedule_interval='@daily',
    catchup=False,
) as dag:

    task_ingest = BashOperator(
        task_id='run_python_ingestion',
        bash_command='cd /opt/airflow/ingestion && python fetch_dummy.py'
    )

    task_transform = BashOperator(
        task_id='run_dbt_transformation',
        bash_command='cd /opt/airflow/transform && dbt run --target dev',
        on_success_callback=on_success_alert # Nếu Transform xong xuôi -> Gọi hàm báo cáo thành công
    )

    task_ingest >> task_transform