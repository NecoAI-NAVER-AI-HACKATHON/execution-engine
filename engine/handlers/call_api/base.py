from typing import Any, Dict

from engine.handlers.call_api.image_analyze import handler_callapi_image_analyze
from engine.handlers.call_api.text_analyze import handler_callapi_text_analyze
from engine.services.ai_api_caller import ClovaStudioClient
from engine.helpers.logger import logger


async def handler_callapi(job: Dict[str, Any]) -> Dict[str, Any]:
    job_id = job.get("id", "")
    subtype = job.get("subtype", "")
    payload = job.get("payload", {}) or {}
    url = payload.get("url", "")
    credentials = payload.get("credentials", {}) or {}
    api_key = credentials.get("API_KEY", "")

    logger.info("Handler CallAPI invoked (job id %s)", job_id)

    # Initialize client
    clova_client = ClovaStudioClient(api_key, url)

    if subtype == "image-analyze":
        return await handler_callapi_image_analyze(job, clova_client)
    if subtype == "text-analyze":
        return await handler_callapi_text_analyze(job, clova_client)
    raise ValueError(f"Unknown callapi subtype: {subtype}")
