from unittest.mock import MagicMock, patch
import requests
from src.utils.alerts import send_alert_notification, task_failure_callback


@patch("src.utils.alerts.requests.post")
def test_send_alert_notification_skips_http_without_webhook(
    mock_post: MagicMock,
    monkeypatch,
) -> None:
    monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
    sent = send_alert_notification("Test Alert", "Something happened", severity="WARNING")
    assert sent is False
    mock_post.assert_not_called()


@patch("src.utils.alerts.requests.post")
def test_send_alert_notification_posts_to_webhook(
    mock_post: MagicMock,
    monkeypatch,
) -> None:
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://example.com/webhook")
    mock_response = MagicMock()
    mock_response.raise_for_status.return_value = None
    mock_post.return_value = mock_response

    sent = send_alert_notification(
        "Failure",
        "Task crashed",
        severity="ERROR",
        metadata={"dag_id": "weather_etl_pipeline"},
    )
    assert sent is True
    mock_post.assert_called_once()


@patch("src.utils.alerts.requests.post")
def test_send_alert_notification_handles_request_error(
    mock_post: MagicMock,
    monkeypatch,
) -> None:
    monkeypatch.setenv("ALERT_WEBHOOK_URL", "https://example.com/webhook")
    mock_post.side_effect = requests.exceptions.Timeout("timed out")

    sent = send_alert_notification("Failure", "Task crashed")
    assert sent is False


@patch("src.utils.alerts.send_alert_notification")
def test_task_failure_callback_extracts_context(mock_send: MagicMock) -> None:
    mock_ti = MagicMock()
    mock_ti.dag_id = "weather_etl_pipeline"
    mock_ti.task_id = "validate_raw_data"
    mock_ti.try_number = 2
    mock_ti.log_url = "http://localhost:8081/log"

    mock_run = MagicMock()
    mock_run.run_id = "manual__2026-12-29"

    task_failure_callback(
        {
            "task_instance": mock_ti,
            "dag_run": mock_run,
            "exception": ValueError("Bad temperature"),
        }
    )

    mock_send.assert_called_once()
    assert mock_send.call_args.kwargs["severity"] == "ERROR"
    assert "weather_etl_pipeline.validate_raw_data" in mock_send.call_args.kwargs["title"]