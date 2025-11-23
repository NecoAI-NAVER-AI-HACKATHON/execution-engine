from typing import Any, Dict, List


def init_none_dict_from_object_definition(input: Dict[str, Any]) -> List[str]:
    if input.get("type") != "object":
        raise ValueError("Input schema is not of type object")
    properties = input.get("properties", {}) or {}
    result = {}
    for key, val in properties.items():
        data_type = val.get("type")
        if data_type == "object":
            result[key] = init_none_dict_from_object_definition(val)
        elif data_type == "array":
            result[key] = []
        elif data_type in ["string", "number", "boolean", "integer"]:
            result[key] = None
    return result
