from typing import Any, Dict

from engine.handlers.data_transform.excel_read import handler_datatransform_excel_read
from engine.handlers.data_transform.merge import handler_datatransform_merge
from engine.handlers.data_transform.split import handler_datatransform_split


async def handler_datatransform(job: Dict[str, Any]) -> Dict[str, Any]:
    subtype = job.get("subtype")
    if subtype == "excel-read":
        return await handler_datatransform_excel_read(job)
    if subtype == "split":
        return await handler_datatransform_split(job)
    if subtype == "merge":
        return await handler_datatransform_merge(job)
    raise ValueError(f"Unknown DataTransform subtype: {subtype}")
