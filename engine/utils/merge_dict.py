from typing import Any, Dict, List


def deep_merge_dicts(dicts: List[Dict[str, Any]]) -> Dict[str, Any]:
    def _merge(a, b):
        if isinstance(a, dict) and isinstance(b, dict):
            out = dict(a)
            for k, v in b.items():
                if k in out:
                    out[k] = _merge(out[k], v)
                else:
                    out[k] = v
            return out
        if isinstance(a, list) and isinstance(b, list):
            return a + b
        if a == b:
            return a
        return [a, b]

    if not dicts:
        return {}
    merged = dicts[0]
    for d in dicts[1:]:
        merged = _merge(merged, d)
    return merged
