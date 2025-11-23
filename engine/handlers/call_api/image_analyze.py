from typing import Any, Dict

from engine.helpers.logger import logger
from engine.services.ai_api_caller import ImageAnalyzer
from engine.utils.extract import extract_key_from_object_input
from engine.utils.init_object import init_none_dict_from_object_definition
from engine.utils.inject import advance_inject_data


async def handler_callapi_image_analyze(
    job: Dict[str, Any], clova_client
) -> Dict[str, Any]:
    payload = job.get("payload", {}) or {}
    url = payload.get("url")
    injected_data = payload.get("injected-data", {}) or {}
    system = payload.get("system", "")
    prompt = payload.get("prompt", "")
    input_schema = payload.get("inputSchema", {}) or {}
    output_schema = payload.get("outputSchema", {}) or {}
    prev_result = payload.get("prev_result", {}) or {}
    if not url:
        raise ValueError("CallAPI missing url in payload")
        # API configuration
    prompt = advance_inject_data(prompt, injected_data)

    image_analyzer = ImageAnalyzer(clova_client, system, prompt)
    # get result from input keys
    keys = extract_key_from_object_input(input_schema)
    for key in keys:
        if key in prev_result:
            image_path = prev_result.get(key)
            try:
                result = image_analyzer.analyze_image_from_url(image_path)
                # result = {
                #     'feedback_type': 'Feature Enhancement Request',
                #     'feedback_name': 'AI Summarizing Tool Enhancements',
                #     'description': 'Suggestion to improve the AI summarizing tool’s capabilities or user interface.',
                #     'team': 'Product Management',
                #     'team_email': 'product.management@company.com',
                # }
                # await asyncio.sleep(0.5)
                if "error" in result:
                    logger.error(f"Image analysis error: {result['error']}")
                    return init_none_dict_from_object_definition(output_schema)
                else:
                    return result
            except Exception as e:
                logger.error(f"Image analysis failed: {e}")
                return init_none_dict_from_object_definition(output_schema)
    raise ValueError("No valid input key found for image analysis")
