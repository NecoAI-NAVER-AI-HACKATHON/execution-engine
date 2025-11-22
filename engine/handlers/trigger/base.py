from typing import Any, Dict


async def handler_trigger(job: Dict[str, Any]) -> Dict[str, Any]:
    return {"triggered": True}
