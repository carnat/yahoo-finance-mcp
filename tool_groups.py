"""
Tool Grouping Layer for LLM Token Efficiency.

Group definitions live in tool_catalog.json so Python, Worker, docs, and smoke
checks can share one machine-readable catalog.
"""

from __future__ import annotations

import copy
import enum
import inspect
import json
import types
from pathlib import Path
from typing import Any, Literal, Union, get_args, get_origin, get_type_hints

from yfmcp.envelope import ErrorCode, _envelope_tool_result, _mcp_failure, _thrown_error_failure
from yfmcp.validation import TICKER_CAPS, normalize_ticker_args, ticker_cap_failure, validate_tool_args


_CATALOG_PATH = Path(__file__).with_name("tool_catalog.json")


def _load_catalog() -> dict[str, Any]:
    with _CATALOG_PATH.open(encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict) or not isinstance(data.get("groups"), dict):
        raise RuntimeError("tool_catalog.json must contain a groups object")
    return data


TOOL_CATALOG = _load_catalog()
TOOL_GROUPS: dict[str, dict[str, Any]] = TOOL_CATALOG["groups"]


def _resolve_handler(handler_name: str, handler_registry: dict):
    handler = handler_registry.get(handler_name)
    if handler is None or not callable(handler):
        raise ValueError(f"Handler '{handler_name}' not found in handler registry")
    return handler


def _is_empty_required_value(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, str):
        return not value.strip()
    if isinstance(value, (list, tuple, set, dict)):
        return not value
    return False


def _matches_annotation(value: Any, annotation: Any, max_items: int | None = None) -> bool:
    """Type check for the grouped boundary; ``max_items`` is the schema maxItems of an array branch (2.12.0)."""
    if annotation in (Any, inspect.Parameter.empty):
        return True
    if annotation is None or annotation is type(None):
        return value is None
    origin = get_origin(annotation)
    args = get_args(annotation)
    if origin in (Union, types.UnionType):
        return any(_matches_annotation(value, option, max_items) for option in args)
    if origin is Literal:
        # ponytail: grouped boundary checks type; handlers own semantic values.
        return any(_matches_annotation(value, type(option)) for option in args)
    if origin is list:
        if isinstance(value, list) and max_items is not None and len(value) > max_items:
            return False
        return isinstance(value, list) and (
            not args or all(_matches_annotation(item, args[0]) for item in value)
        )
    if origin is dict:
        return isinstance(value, dict) and (
            len(args) < 2
            or all(
                _matches_annotation(key, args[0]) and _matches_annotation(item, args[1])
                for key, item in value.items()
            )
        )
    if origin is tuple:
        if not isinstance(value, tuple):
            return False
        if len(args) == 2 and args[1] is Ellipsis:
            return all(_matches_annotation(item, args[0]) for item in value)
        return len(args) == len(value) and all(
            _matches_annotation(item, expected) for item, expected in zip(value, args)
        )
    if annotation is float:
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if annotation is int:
        return isinstance(value, int) and not isinstance(value, bool)
    if isinstance(annotation, type) and issubclass(annotation, enum.Enum):
        # A JSON caller sends an enum's value, never the Enum member; as with Literal, the boundary checks the type
        # and the handler owns the value (2.25.2, F31: every get_ownership_holders holder_type was refused).
        return isinstance(value, annotation) or any(isinstance(value, type(member.value)) for member in annotation)
    if isinstance(annotation, type):
        return isinstance(value, annotation)
    return True


def _input_failure(
    tool: str,
    message: str,
    *,
    missing_params: list[str] | None = None,
    invalid_params: list[str] | None = None,
    unexpected_params: list[str] | None = None,
    expected_params: list[str] | None = None,
) -> str:
    details = {
        "missingParams": missing_params or [],
        "invalidParams": invalid_params or [],
        "unexpectedParams": unexpected_params or [],
        "expectedParams": expected_params or [],
        "recommendedNextAction": "CORRECT_TOOL_PARAMS",
    }
    response = _mcp_failure(
        tool,
        ErrorCode.INPUT_VALIDATION_ERROR,
        message,
        meta_extra={"error_extra": details},
    )
    parsed = json.loads(response)
    if parsed.get("error") is True:
        parsed.update(details)
        return json.dumps(parsed)
    return response


def _inline_local_schema_refs(schema: dict[str, Any]) -> dict[str, Any]:
    """Inline Pydantic-local refs so each action schema is self-contained."""
    definitions = schema.get("$defs")
    definitions = definitions if isinstance(definitions, dict) else {}

    def _walk(value: Any, seen: frozenset[str] = frozenset()) -> Any:
        if isinstance(value, list):
            return [_walk(item, seen) for item in value]
        if not isinstance(value, dict):
            return value
        reference = value.get("$ref")
        if isinstance(reference, str) and reference.startswith("#/$defs/"):
            name = reference.removeprefix("#/$defs/")
            target = definitions.get(name)
            if isinstance(target, dict) and name not in seen:
                return _walk(copy.deepcopy(target), seen | {name})
        return {
            key: _walk(item, seen)
            for key, item in value.items()
            if key != "$defs"
        }

    resolved = _walk(copy.deepcopy(schema))
    return resolved if isinstance(resolved, dict) else {}


def _grouped_input_schema(
    group_name: str,
    group_def: dict[str, Any],
    contract_registry: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    actions = group_def.get("actions")
    if not isinstance(actions, dict) or not actions:
        raise RuntimeError(f"Grouped tool '{group_name}' has no actions")

    branches: list[dict[str, Any]] = []
    for action, handler_name in actions.items():
        contract = contract_registry.get(handler_name)
        if not isinstance(contract, dict):
            raise RuntimeError(
                f"No canonical input schema for grouped action "
                f"'{group_name}.{action}' ({handler_name})"
            )
        params_schema = _inline_local_schema_refs(contract)
        if params_schema.get("type") != "object" or not isinstance(
            params_schema.get("properties"), dict
        ):
            raise RuntimeError(
                f"Canonical input schema for '{group_name}.{action}' is not an object"
            )
        params_schema.pop("title", None)
        params_schema["additionalProperties"] = False
        required_params = params_schema.get("required")
        branch_required = ["action"]
        if isinstance(required_params, list) and required_params:
            branch_required.append("params")
        branches.append(
            {
                "title": action,
                "type": "object",
                "properties": {
                    "action": {
                        "type": "string",
                        "const": action,
                        "enum": [action],
                    },
                    "params": params_schema,
                },
                "required": branch_required,
                "additionalProperties": False,
            }
        )

    return {
        "type": "object",
        "properties": {
            "action": {"type": "string", "enum": list(actions)},
            "params": {
                "type": "object",
                "description": (
                    "Arguments for the selected action. The matching oneOf branch "
                    "defines allowed and required fields."
                ),
            },
        },
        "required": ["action"],
        "oneOf": branches,
        "additionalProperties": False,
    }


async def _route_grouped_call(
    group_name: str,
    action: str,
    params: dict[str, Any] | None,
    handler_registry: dict,
) -> str:
    group = TOOL_GROUPS.get(group_name)
    if group is None:
        return _input_failure(group_name, f"Unknown grouped tool '{group_name}'.")
    if not isinstance(action, str) or not action.strip():
        return _input_failure(group_name, "action is required.")
    action = action.strip()
    handler_name = group["actions"].get(action)
    if handler_name is None:
        valid_actions = sorted(group["actions"])
        return _input_failure(
            group_name,
            f"Unknown action '{action}' for grouped tool '{group_name}'. "
            f"Valid actions: {', '.join(valid_actions)}.",
        )
    if params is None:
        params = {}
    if not isinstance(params, dict):
        return _input_failure(action, "params must be an object when provided.")
    # Class-share tickers ("BRK.B") take Yahoo's hyphen form first, as the Worker's dispatcher does (4.2.1).
    params = normalize_ticker_args(action, params)
    # Ticker caps come before the shape check, as in the Worker (2.12.0, Q3c).
    cap_failure = ticker_cap_failure(action, params)
    if cap_failure is not None:
        return cap_failure

    try:
        handler = _resolve_handler(handler_name, handler_registry)
    except ValueError as exc:
        return _mcp_failure(action, ErrorCode.PROVIDER_ERROR, str(exc))

    signature = inspect.signature(handler)
    parameters = {
        name: parameter
        for name, parameter in signature.parameters.items()
        if parameter.kind
        in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    }
    accepts_extra = any(
        parameter.kind == inspect.Parameter.VAR_KEYWORD
        for parameter in signature.parameters.values()
    )
    expected = list(parameters)
    required = [
        name
        for name, parameter in parameters.items()
        if parameter.default is inspect.Parameter.empty
    ]
    missing = [name for name in required if name not in params]
    empty = [
        name
        for name in required
        if name in params and _is_empty_required_value(params[name])
    ]
    unexpected = [] if accepts_extra else sorted(set(params) - set(parameters))
    try:
        type_hints = get_type_hints(handler)
    except (NameError, TypeError):
        type_hints = {}
    invalid_types = sorted(
        name
        for name, value in params.items()
        if name in parameters
        and not _matches_annotation(
            value,
            type_hints.get(name, parameters[name].annotation),
            # The ticker array's schema maxItems comes from tool_catalog.json tickerCaps (2.12.0, Q3c).
            TICKER_CAPS.get(action) if name == "ticker" else None,
        )
    )
    invalid = sorted(set(empty + invalid_types))
    if missing or invalid or unexpected:
        reasons = []
        if missing:
            reasons.append(f"missing required parameter(s): {', '.join(missing)}")
        if empty:
            reasons.append(f"empty required parameter(s): {', '.join(empty)}")
        typed_invalid = [name for name in invalid_types if name not in empty]
        if typed_invalid:
            reasons.append(f"invalid parameter value(s): {', '.join(typed_invalid)}")
        if unexpected:
            reasons.append(f"unexpected parameter(s): {', '.join(unexpected)}")
        return _input_failure(
            action,
            f"Invalid params for '{action}': {'; '.join(reasons)}.",
            missing_params=missing,
            invalid_params=invalid,
            unexpected_params=unexpected,
            expected_params=expected,
        )

    try:
        bound = signature.bind(**params)
    except TypeError as exc:
        return _input_failure(
            action,
            f"Invalid params for '{action}': {exc}.",
            invalid_params=sorted(params),
            expected_params=expected,
        )
    # The tool-call gate (2.12.0, Q3b/Q3c) runs before any handler code or fetch, as expanded mode's wrapper does.
    gate_failure = validate_tool_args(action, params)
    if gate_failure is not None:
        return gate_failure
    try:
        result = handler(*bound.args, **bound.kwargs)
        if inspect.isawaitable(result):
            result = await result
    except Exception as exc:  # noqa: BLE001 - a thrown error is a coded failure, as in the Worker (4.0.2, PY-2)
        return _thrown_error_failure(action, exc)
    return _envelope_tool_result(action, result)


def register_grouped_tools(
    server,
    handler_registry: dict,
    contract_registry: dict[str, dict[str, Any]],
) -> None:
    """Register domain-grouped meta-tools on a ``yfmcp.app.YfmcpServer``.

    Each meta-tool accepts:
      - action: str (required) โ€” which sub-action to invoke
      - params: dict (optional) โ€” parameters for the sub-action (e.g. ticker, period, etc.)

    ``handler_registry`` maps handler function name -> function (see
    ``yfmcp.app.build_handler_registry``). This replaces the 113 individual tool
    registrations with 11 grouped tools, reducing LLM token overhead.
    """

    def _make_handler(gn, registry):
        async def handler(action: str, params: dict | None = None) -> str:
            return await _route_grouped_call(gn, action, params, registry)
        handler.__name__ = gn
        handler.__qualname__ = gn
        return handler

    for group_name, group_def in TOOL_GROUPS.items():
        handler = _make_handler(group_name, handler_registry)
        server.tool(
            name=group_name,
            description=group_def["description"],
        )(handler)
        server.set_input_schema(
            group_name,
            _grouped_input_schema(
                group_name,
                group_def,
                contract_registry,
            ),
        )
