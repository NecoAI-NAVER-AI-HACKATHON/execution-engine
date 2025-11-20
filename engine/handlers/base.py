# ---------------- Node Handlers (demo / test) ----------------
# Các handler trả dict result. Nếu raise Exception => worker sẽ gọi retry flow.


import asyncio
from datetime import datetime, timezone
import json
import re
from typing import Any, Dict

import pandas as pd

from engine.helpers.file_reader import FileReaderClient

from ..helpers.mail_sender import MailSenderClient
from ..helpers.redis import store_partial_for_item, try_merge_item
from ..helpers.callapi import ChatbotTextAnalyzer, ClovaStudioClient, ImageAnalyzer
from ..helpers.evaluator import evaluate_rule


async def handler_trigger(job: Dict[str, Any]) -> Dict[str, Any]:
    # Demo trigger handler: simply return payload as result
    payload = job.get("payload", {}) or {}
    await asyncio.sleep(0.1)  # simulate small delay
    return {"triggered": True, "payload": payload}


# ---- Tổng quát: tự động thay thế bất kỳ placeholder dạng {{key}} ----
def inject_data(prompt: str, data: dict):
    result = prompt
    for key, value in data.items():
        placeholder = f"{{{{{key}}}}}"  # tạo chuỗi {{teams_data}}, {{image}}, ...
        if isinstance(value, (dict, list)):
            value = json.dumps(value, ensure_ascii=False)
        else:
            value = str(value)
        result = result.replace(placeholder, value)
    return result


# ---- Tổng quát: tự động thay thế bất kỳ placeholder dạng {{json.key}} ----
def inject_output(prompt: str, data: dict):
    result = prompt
    for key, value in data.items():
        placeholder = (
            f"{{{{json.{key}}}}}"  # tạo chuỗi {{json.teams_data}}, {{json.image}}, ...
        )
        if isinstance(value, (dict, list)):
            value = json.dumps(value, ensure_ascii=False)
        else:
            value = str(value)
        result = result.replace(placeholder, value)
    return result


def advance_inject_data(prompt: str, data: dict):
    """Render {{xxx}} trong chuỗi template"""
    pattern = r"\{\{\s*([a-zA-Z0-9_]+)\s*\}\}"

    def replacer(match):
        key = match.group(1)
        return str(data.get(key, ""))

    return re.sub(pattern, replacer, prompt)


def advance_inject_output(template_str: str, data: dict):
    """Render {{json.xxx}} trong chuỗi template"""
    pattern = r"\{\{\s*json\.([a-zA-Z0-9_]+)\s*\}\}"

    def replacer(match):
        key = match.group(1)
        return str(data.get(key, ""))

    return re.sub(pattern, replacer, template_str)


async def handler_callapi_image_analyze(
    job: Dict[str, Any], clova_client
) -> Dict[str, Any]:
    print("Handler CallAPI Image Analyze invoked")
    payload = job.get("payload", {}) or {}
    url = payload.get("url")
    injected_data = payload.get("injected-data", {}) or {}
    system = payload.get("system", "")
    prompt = payload.get("prompt", "")
    input_schema = payload.get("inputSchema", {}) or {}
    prev_result = payload.get("prev_result", {}) or {}
    if not url:
        raise ValueError("CallAPI missing url in payload")
        # API configuration
    prompt = advance_inject_data(prompt, injected_data)
    # print("Injected prompt:", prompt)

    image_analyzer = ImageAnalyzer(clova_client, system, prompt)
    # get result from input keys
    if input_schema.get("type") == "object":
        for key, val in input_schema.get("properties", {}).items():
            if key in prev_result:
                image_path = prev_result.get(key)
                # image_path = "a6f0280541d09c99126e7ae737b802c1_600x.jpg"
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
                        raise RuntimeError(f"Image analysis error: {result['error']}")
                    else:
                        return result
                except Exception as e:
                    raise RuntimeError(f"Image analysis failed: {e}")


async def handler_callapi_text_analyze(
    job: Dict[str, Any], clova_client
) -> Dict[str, Any]:
    print("Handler CallAPI Text Analyze invoked")
    payload = job.get("payload", {}) or {}
    url = payload.get("url")
    system = payload.get("system", "")
    prompt = payload.get("prompt", "")
    prev_result = payload.get("prev_result", {}) or {}
    if not url:
        raise ValueError("CallAPI missing url in payload")
    # API configuration
    prompt = inject_data(prompt, prev_result)
    # print("Injected prompt:", prompt)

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


async def handler_callapi(job: Dict[str, Any]) -> Dict[str, Any]:
    print("Handler CallAPI invoked")
    subtype = job.get("subtype", "call")
    payload = job.get("payload", {}) or {}
    url = payload.get("url", "")
    credentials = payload.get("credentials", {}) or {}
    api_key = credentials.get("API_KEY", "")

    # API_KEY = "nv-be8e6ef06ab44ae6b42c8a7917669339IlHe"
    # ENDPOINT = "https://clovastudio.stream.ntruss.com/v3/chat-completions/HCX-005"

    # Initialize client
    clova_client = ClovaStudioClient(api_key, url)

    if subtype == "image-analyze":
        return await handler_callapi_image_analyze(job, clova_client)
    if subtype == "text-analyze":
        # For demo, we only implement image-analyze subtype
        return await handler_callapi_text_analyze(job, clova_client)


async def handler_datatransform_excel_read(job: Dict[str, Any]) -> list[Dict[str, Any]]:
    print("Handler Excel Read invoked")
    payload = job.get("payload", {}) or {}
    spreadsheet_id = payload.get("spreadsheetId")
    range_name = payload.get("rangeName")
    client = FileReaderClient(spreadsheet_id=spreadsheet_id)
    try:
        rows = client.parse2json(range_name)
        rows = rows[:2]  # take 2 rows for demo
        # change timestamp columns to ISO format strings
        for row in rows:
            for k, v in row.items():
                if isinstance(v, pd.Timestamp):
                    row[k] = v.isoformat()
        return rows
    except Exception as e:
        print(f"Error fetching spreadsheet values: {e}")


async def handler_datatransform_split(job: Dict[str, Any]) -> Dict[str, Any]:
    print("Handler DataTransform Split invoked")
    payload = job.get("payload", {}) or {}
    arr = payload.get("prev_result") or []
    return {"children": arr}


async def handler_datatransform_merge(job: Dict[str, Any]) -> Dict[str, Any]:
    print("Handler DataTransform Merge invoked")
    instance_id = job.get("instance_id")
    node_name = job.get("node_name")
    payload = job.get("payload", {}) or {}
    from_node = payload.get("from_node")
    prev_result = payload.get("prev_result") or {}
    SOURCES_BY_TARGET = job.get("sources_by_target", {}) or {}
    # Determine an item id to group partials: prefer payload.item_id then result.item_id then exec_id
    item_id = payload.get("item_id") or None

    # use redis helper that stores partial per item/source
    await store_partial_for_item(
        instance_id, node_name, item_id, from_node, prev_result
    )
    result = await try_merge_item(instance_id, node_name, item_id, SOURCES_BY_TARGET)
    if result is not None:
        return result
    # else:
    #     pass


async def handler_datatransform(job: Dict[str, Any]) -> Dict[str, Any]:
    print("Handler DataTransform invoked")
    subtype = job.get("subtype")
    if subtype == "excel-read":
        return await handler_datatransform_excel_read(job)
    if subtype == "split":
        return await handler_datatransform_split(job)
    if subtype == "merge":
        return await handler_datatransform_merge(job)
    raise ValueError(f"Unknown DataTransform subtype: {subtype}")


async def handler_if(job: Dict[str, Any]) -> Dict[str, Any]:
    print("Handler If invoked")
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
    if isinstance(prev_result, list):
        prev_result = prev_result[0]

    # payload may have 'field', 'operator', 'value' (from your workflow schema) OR 'cond' expression
    # cond_expr = payload.get("cond") or payload.get("expression")
    # The workflow JSON provided uses parameters.field/operator/value pattern.
    # if not cond_expr:
    #     # build expression if field/operator/value present
    #     f = payload.get("field")
    #     op = payload.get("operator")
    #     val = payload.get("value")
    #     if f and op and (val is not None):
    #         # f may be like "{{json.team}}" — we'll assume payload prev_result included or ctx has 'prev_result'
    #         # Simplify: allow f to be 'prev_result.team' or 'prev_result["team"]'
    #         # Build a safe context from ctx
    #         # For simplicity, if f contains 'prev_result' we evaluate on ctx
    #         # We'll create an expression like "prev_result.get('team') == 'Others'" (but safe_eval expects python ops)
    #         cond_expr = None
    #         # attempt to resolve f to ctx var path
    #         # e.g., f="{{json.team}}" or "prev_result.team" -> try to extract path
    #         key = None
    #         if isinstance(f, str) and ("prev_result" in f or "json" in f):
    #             # try to map to ctx['prev_result'].get('team')
    #             # crude replace
    #             key = (
    #                 f.replace("{{", "")
    #                 .replace("}}", "")
    #                 .replace("json.", "prev_result.")
    #             )
    #             # create expression
    #             # if val is a string, wrap in quotes
    #             if isinstance(val, str):
    #                 val_repr = repr(val)
    #             else:
    #                 val_repr = str(val)
    #             cond_expr = f"{key} {op} {val_repr}"
    #     else:
    #         raise ValueError("If node missing condition")
    # evaluate cond_expr with ctx
    try:
        ok, _ = evaluate_rule(rule, prev_result)
    except Exception as e:
        print("Rule:", rule)
        print("Prev result:", prev_result)
        raise RuntimeError(f"Condition evaluation error: {e}")
    chosen = payload.get("trueNodeName") if ok else payload.get("falseNodeName")
    return {
        "chosen": chosen,
        "condition_result": ok,
        "passed_result": prev_result,
    }


async def handler_loop(job: Dict[str, Any]) -> Dict[str, Any]:
    payload = job.get("payload", {}) or {}
    items = payload.get("items") or []
    children = []
    for it in items:
        children.append({"item": it})
    return {"children": children}


async def handler_email(job: Dict[str, Any]) -> Dict[str, Any]:
    print("Handler Email invoked")
    # Demo sending email
    await asyncio.sleep(0.1)
    job_id = job.get("job_id", "unknown")
    payload = job.get("payload", {}) or {}
    to = payload.get("to")
    subject = payload.get("subject")
    body = payload.get("body")
    prev_result = payload.get("prev_result", {}) or {}

    client = MailSenderClient(job_id, to, subject, body)
    result = client.send(prev_result)
    return result
