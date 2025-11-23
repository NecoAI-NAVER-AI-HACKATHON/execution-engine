from typing import Any, Dict


async def handler_trigger(job: Dict[str, Any], subtype: str) -> Dict[str, Any]:
    return {"triggered": True}
