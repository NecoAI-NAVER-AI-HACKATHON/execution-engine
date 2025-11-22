from typing import Any, Dict

from engine.handlers.output.send_mail import handler_output_send_mail


async def handler_output(job: Dict[str, Any]) -> Dict[str, Any]:
    subtype = job.get("subtype", "")

    if subtype == "mail-writer":
        return await handler_output_send_mail(job)
    raise ValueError(f"Unknown output subtype: {subtype}")
