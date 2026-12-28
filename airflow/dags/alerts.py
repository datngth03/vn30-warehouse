"""Send a message when a task has failed for good, after its last retry.

ALERT_WEBHOOK_URL takes a Slack incoming webhook. For Discord, add /slack to
the end of its webhook URL. Without it, the failure is only written to the log.
"""

import json
import logging
import os
import urllib.request

log = logging.getLogger(__name__)


def notify_failure(context) -> None:
    task = context["task_instance"]
    text = (
        f"{task.dag_id}.{task.task_id} failed after {task.try_number} attempt(s)\n"
        f"Run: {task.run_id}\nError: {context.get('exception')}\nLog: {task.log_url}"
    )
    log.error(text)
    url = os.getenv("ALERT_WEBHOOK_URL")
    if not url:
        return
    request = urllib.request.Request(
        url,
        data=json.dumps({"text": text}).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        urllib.request.urlopen(request, timeout=10).close()
    except OSError as problem:
        # Never log the URL: whoever has it can post to the channel.
        log.error("The alert could not be sent: %s", type(problem).__name__)
