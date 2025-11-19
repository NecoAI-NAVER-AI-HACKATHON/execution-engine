# ---------------- Safe expression evaluator (for If) ----------------
import ast
from typing import Any, Dict
import re
import operator

# ALLOWED_AST_NODES = {
#     "Expression",
#     "BoolOp",
#     "BinOp",
#     "UnaryOp",
#     "Compare",
#     "Call",
#     "Name",
#     "Load",
#     "Constant",
#     "And",
#     "Or",
#     "Not",
#     "Eq",
#     "NotEq",
#     "Lt",
#     "LtE",
#     "Gt",
#     "GtE",
#     "Add",
#     "Sub",
#     "Mult",
#     "Div",
#     "Mod",
#     "Pow",
#     "USub",
#     "UAdd",
#     "List",
#     "Tuple",
#     "Dict",
# }


# def _validate_ast(node: ast.AST):
#     nodename = type(node).__name__
#     if nodename not in ALLOWED_AST_NODES:
#         raise ValueError(f"Disallowed AST node: {nodename}")
#     for child in ast.iter_child_nodes(node):
#         _validate_ast(child)


# def safe_eval(expr: str, ctx: Dict[str, Any]) -> Any:
#     """Evaluate expression safely (limited AST)."""
#     try:
#         parsed = ast.parse(expr, mode="eval")
#     except SyntaxError as e:
#         raise ValueError(f"Invalid expression syntax: {e}")
#     _validate_ast(parsed)
#     code = compile(parsed, filename="<safe_eval>", mode="eval")
#     return eval(code, {"__builtins__": {}}, ctx)


# ------------- operators -------------
OPERATORS = {
    "==": operator.eq,
    "!=": operator.ne,
    ">": operator.gt,
    "<": operator.lt,
    ">=": operator.ge,
    "<=": operator.le,
}

# ------------- safe AST whitelist (no Call) -------------
ALLOWED_AST_NODES = {
    "Expression",
    "BoolOp",
    "BinOp",
    "UnaryOp",
    "Compare",
    "Name",
    "Load",
    "Constant",
    "And",
    "Or",
    "Not",
    "Eq",
    "NotEq",
    "Lt",
    "LtE",
    "Gt",
    "GtE",
    "Add",
    "Sub",
    "Mult",
    "Div",
    "Mod",
    "Pow",
    "USub",
    "UAdd",
    "List",
    "Tuple",
    "Dict",
    "Subscript",
    "Index",  # Subscript to allow prev_result['k']
    "In",
    "NotIn",
}


def _validate_ast(node: ast.AST):
    nodename = type(node).__name__
    if nodename not in ALLOWED_AST_NODES:
        raise ValueError(f"Disallowed AST node: {nodename}")
    for child in ast.iter_child_nodes(node):
        _validate_ast(child)


def safe_eval(expr: str, ctx: Dict[str, Any]) -> Any:
    """
    Evaluate expression with a restricted AST (no function calls).
    ctx: dict of allowed variable names -> values (e.g., {'prev_result': {...}}).
    """
    try:
        parsed = ast.parse(expr, mode="eval")
    except SyntaxError as e:
        raise ValueError(f"Invalid expression syntax: {e}")
    _validate_ast(parsed)
    code = compile(parsed, filename="<safe_eval>", mode="eval")
    return eval(code, {"__builtins__": {}}, ctx)


# ------------- placeholder resolver -------------
PLACEHOLDER_PATTERN = re.compile(r"\{\{json\.([^\}]+)\}\}")


def resolve_json_placeholder(expr: str, prev_result: Dict[str, Any]):
    """
    If expr is exactly a single placeholder {{json.a.b}}, return the resolved value.
    If not, return None.
    """
    m = PLACEHOLDER_PATTERN.fullmatch(expr.strip())
    if not m:
        return None
    path = m.group(1).split(".")
    val = prev_result
    for k in path:
        if not isinstance(val, dict) or k not in val:
            return None
        val = val[k]
    return val


# ------------- main rule evaluator -------------
def evaluate_rule(
    rule: Dict[str, Any], prev_result: Dict[str, Any]
) -> tuple[bool, str]:
    """
    rule: {
      "field": "{{json.team}}", or "prev_result['team']" etc.
      "operator": "==",
      "value": "Others",
      "trueNodeName": "...",
      "falseNodeName": "..."
    }
    Returns chosen node name.
    """
    field = rule.get("field")
    op = rule.get("operator")
    value = rule.get("value")
    if not field or not op:
        raise ValueError("Missing field/operator in rule")

    # 1) Try direct resolve of placeholder -> avoid eval when possible
    resolved = None
    if isinstance(field, str):
        resolved = resolve_json_placeholder(field, prev_result)

    if resolved is not None and op in OPERATORS:
        # compare directly with proper typing
        comparator = OPERATORS[op]
        result = comparator(resolved, value)
        return result, None  # rule["trueNodeName"] if result else rule["falseNodeName"]

    # 2) Otherwise build safe expression and evaluate
    # Build expression: prefer using prev_result[...] access form
    # If field is placeholder like {{json.team}}, convert to prev_result['team']
    expr_field = field
    if isinstance(field, str):
        # replace all {{json.a.b}} with prev_result['a']['b']
        def _repl(m):
            parts = m.group(1).split(".")
            return "prev_result" + "".join(f"['{p}']" for p in parts)

        expr_field = PLACEHOLDER_PATTERN.sub(_repl, field)

    # prepare value literal representation in python syntax:
    # NOTE: do not use string concatenation with user input — use expression building with constants.
    # We'll create final expression using python literal for value via repr()
    if isinstance(value, str):
        value_literal = repr(value)
    else:
        value_literal = repr(value)

    expr = f"{expr_field} {op} {value_literal}"

    # Evaluate safely with controlled ctx
    ctx = {"prev_result": prev_result}
    try:
        ok = bool(safe_eval(expr, ctx))
    except Exception as e:
        raise RuntimeError(f"Condition evaluation error: {e}")

    return ok, expr  # rule["trueNodeName"] if ok else rule["falseNodeName"]
