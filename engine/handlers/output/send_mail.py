from typing import Any, Dict

from engine.helpers.logger import logger
from engine.services.mail_sender import MailSenderClient


async def handler_output_send_mail(job: Dict[str, Any]) -> Dict[str, Any]:
    job_id = job.get("job_id", "unknown")
    payload = job.get("payload", {}) or {}
    to = payload.get("to")
    subject = payload.get("subject")
    body = payload.get("body")
    prev_result = payload.get("prev_result", {}) or {}
    logger.info("Handler Send Mail invoked for job_id=%s", job_id)

    client = MailSenderClient(job_id, to, subject, body)
    result = client.send(prev_result)
    return result
