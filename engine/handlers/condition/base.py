from typing import Any, Dict

from engine.helpers.evaluator import evaluate_rule
from engine.helpers.logger import logger


async def handler_if(job: Dict[str, Any]) -> Dict[str, Any]:
    job_id = job.get("job_id", "unknown")
    payload = job.get("payload", {}) or {}
    f = payload.get("field")
    op = payload.get("operator")
    val = payload.get("value")
    trueNodeName = payload.get("trueNodeName")
    falseNodeName = payload.get("falseNodeName")
    rule = {
        "field": f,
        "operator": op,
        "value": val,
        "trueNodeName": trueNodeName,
        "falseNodeName": falseNodeName,
    }
    prev_result = payload.get("prev_result", {}) or {}

    logger.info("Handler If invoked (job id %s)", job_id)

    if isinstance(prev_result, list):
        prev_result = prev_result[0]

    try:
        ok, _ = evaluate_rule(rule, prev_result)
        chosen = payload.get("trueNodeName") if ok else payload.get("falseNodeName")

        return {
            "chosen": chosen,
            "condition_result": ok,
            "passed_result": prev_result,
        }
    except Exception as e:
        print("Rule:", rule)
        print("Prev result:", prev_result)
        logger.error(f"Condition evaluation error: {e}")
        return {
            "chosen": "EndNode",
            "condition_result": False,
            "passed_result": prev_result,
        }
