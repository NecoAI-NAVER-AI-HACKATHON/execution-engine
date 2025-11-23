from typing import Any, Dict, List


def extract_key_from_object_input(input: Dict[str, Any]) -> List[str]:
    if input.get("type") != "object":
        raise ValueError("Input schema is not of type object")
    properties = input.get("properties", {}) or {}
    result = []
    for key, _ in properties.items():
        result.append(key)
    return result
