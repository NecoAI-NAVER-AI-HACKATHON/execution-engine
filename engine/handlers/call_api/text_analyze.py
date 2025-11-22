from typing import Any, Dict

from engine.services.ai_api_caller import ChatbotTextAnalyzer
from engine.utils.inject import inject_data


async def handler_callapi_text_analyze(
    job: Dict[str, Any], clova_client
) -> Dict[str, Any]:
    payload = job.get("payload", {}) or {}
    url = payload.get("url")
    system = payload.get("system", "")
    prompt = payload.get("prompt", "")
    prev_result = payload.get("prev_result", {}) or {}
    if not url:
        raise ValueError("CallAPI missing url in payload")
    # API configuration
    prompt = inject_data(prompt, prev_result)

    text_analyzer = ChatbotTextAnalyzer(clova_client, system, prompt)
    try:
        result = text_analyzer.analyze_text(prompt)
        # result = {
        #     'problem': 'The user is asking for a structured output of analyzed customer feedback in JSON format, but no specific customer feedback was provided.',
        #     'solution': 'Ask ChatGPT.',
        # }
        # await asyncio.sleep(0.5)
        if "error" in result:
            raise RuntimeError(f"Text analysis error: {result['error']}")
        else:
            return result
    except Exception as e:
        raise RuntimeError(f"Text analysis failed: {e}")
