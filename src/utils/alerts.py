from datetime import datetime, timezone
import os
from typing import Any, Dict, Optional
import requests
from src.utils.logger import logger


def send_alert_notification(
    title: str,
    message: str,
    severity: str = "ERROR",
    metadata: Optional[Dict[str, Any]] = None,
) -> bool:
    timestamp = datetime.now(timezone.utc).isoformat()
    payload_summary = {
        "severity": severity,
        "title": title,
        "message": message,
        "timestamp_utc": timestamp,
        "metadata": metadata or {},
    }

    log_fn = logger.error if severity == "ERROR" else logger.warning
    log_fn(f"[ALERT:{severity}] {title} | {message} | context={payload_summary['metadata']}")

    webhook_url = os.getenv("ALERT_WEBHOOK_URL", "").strip()
    if not webhook_url:
        return False

    formatted_text = (
        f"**[{severity}] {title}**\n"
        f"{message}\n"
        f"• **Time (UTC):** `{timestamp}`\n"
    )
    if metadata:
        details = "\n".join(f"• **{key}:** `{value}`" for key, value in metadata.items())
        formatted_text = f"{formatted_text}{details}"

    try:
        response = requests.post(
            webhook_url,
            json={"content": formatted_text, "text": formatted_text},
            timeout=5.0,
        )
        response.raise_for_status()
        return True
    except requests.exceptions.RequestException as exc:
        logger.error(f"Failed to dispatch webhook alert: {exc}")
        return False


def task_failure_callback(context: Dict[str, Any]) -> None:
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exception = context.get("exception")

    dag_id = getattr(ti, "dag_id", "unknown_dag")
    task_id = getattr(ti, "task_id", "unknown_task")
    run_id = getattr(dag_run, "run_id", context.get("run_id", "unknown_run"))
    try_number = getattr(ti, "try_number", 1)
    log_url = getattr(ti, "log_url", "N/A")

    send_alert_notification(
        title=f"Airflow Task Failed: {dag_id}.{task_id}",
        message=f"Exception: {exception or 'Unknown failure'}",
        severity="ERROR",
        metadata={
            "dag_id": dag_id,
            "task_id": task_id,
            "run_id": run_id,
            "try_number": try_number,
            "log_url": log_url,
        },
    )