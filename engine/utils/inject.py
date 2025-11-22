import json
import re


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
