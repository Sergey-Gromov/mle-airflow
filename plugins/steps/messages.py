import requests
from airflow.models import Variable


def _send_telegram_message(text):
    token = Variable.get("telegram_bot_token")
    chat_id = Variable.get("telegram_chat_id")
    try:
        response = requests.post(
            f"https://api.telegram.org/bot{token}/sendMessage",
            json={"chat_id": chat_id, "text": text},
            timeout=10,
        )
    except requests.RequestException:
        raise RuntimeError("Не удалось подключиться к Telegram Bot API") from None

    if not response.ok:
        raise RuntimeError(f"Ошибка отправки в Telegram (HTTP {response.status_code})")


def send_telegram_success_message(context):
    dag_run = context["dag_run"]
    _send_telegram_message(f"DAG {dag_run.dag_id} завершился успешно. {dag_run.run_id}")


def send_telegram_failure_message(context):
    dag_run = context["dag_run"]
    _send_telegram_message(f"DAG {dag_run.dag_id} завершился с ошибкой. {dag_run.run_id}")
