"""Request compatibility for newer Claude serving endpoints.

Claude 5.x endpoints on Databricks reject two things older code paths send by default:

* ``temperature`` -- any value, including null. Every 5.x model checked (Sonnet, Opus and
  Haiku 5.5) returns ``BAD_REQUEST: ... does not support the temperature parameter``.
* forced tool use -- ``tool_choice`` of type ``tool``/``any``, and therefore
  ``response_format: json_schema`` and AI_QUERY ``responseFormat`` (both are translated
  into a forced tool call). Sonnet and Opus 5.5 reject it; Haiku 5.5 accepts it.
  Unforced tools (``tool_choice: auto``) and prompted JSON work everywhere.

Capability is decided by a name rule plus a per-process memo learned from the error text,
so an endpoint the rule does not recognise (a provisioned-throughput or external endpoint
serving a 5.x model under another name) is handled after its first rejection.

Use ``chat_model()`` instead of constructing ``ChatDatabricks`` directly, and
``completion_kwargs()`` for OpenAI-client calls.
"""

from __future__ import annotations

import logging
import re
from typing import Any, Dict, Iterable, Optional

logger = logging.getLogger(__name__)

# Matches databricks-claude-sonnet-5-5, system.ai.claude-opus-5, claude-fable-5-2, ...
_CLAUDE5 = re.compile(r"claude-(sonnet|opus|haiku|fable)-5(?:[-.]\d+)?(?:$|[^\d])", re.I)
# Haiku 5.x accepts forced tool use; the others do not.
_CLAUDE5_NO_FORCED_TOOLS = re.compile(r"claude-(sonnet|opus|fable)-5(?:[-.]\d+)?(?:$|[^\d])", re.I)

_TEMPERATURE_ERROR = re.compile(r"does not support the temperature parameter", re.I)
_FORCED_TOOL_ERROR = re.compile(
    r"(tool_choice[^\n]{0,80}not supported|requires forced tool use|"
    r"forced tool use[^\n]{0,40}reject)", re.I,
)

_no_temperature: set = set()
_no_forced_tools: set = set()


def _key(endpoint: Optional[str]) -> str:
    return (endpoint or "").strip().lower()


def rejects_temperature(endpoint: Optional[str]) -> bool:
    """True if requests to ``endpoint`` must not carry a temperature."""
    k = _key(endpoint)
    return bool(k) and (k in _no_temperature or bool(_CLAUDE5.search(k)))


def supports_forced_tools(endpoint: Optional[str]) -> bool:
    """False if ``endpoint`` rejects forced tool use / json_schema structured output."""
    k = _key(endpoint)
    return not (k and (k in _no_forced_tools or _CLAUDE5_NO_FORCED_TOOLS.search(k)))


def note_error(endpoint: Optional[str], exc: BaseException) -> bool:
    """Learn a capability from a rejected request. Returns True if something new was learned
    (so retrying the same request without the offending parameter is worthwhile)."""
    k = _key(endpoint)
    if not k:
        return False
    msg = str(exc)
    learned = False
    if _TEMPERATURE_ERROR.search(msg) and k not in _no_temperature:
        _no_temperature.add(k)
        learned = True
    if _FORCED_TOOL_ERROR.search(msg) and k not in _no_forced_tools:
        _no_forced_tools.add(k)
        learned = True
    if learned:
        logger.info("Endpoint %s capability learned from error: %s", endpoint, msg[:160])
    return learned


def completion_kwargs(endpoint: Optional[str], **params: Any) -> Dict[str, Any]:
    """Request kwargs for an OpenAI-compatible call, minus parameters ``endpoint`` rejects."""
    out = dict(params)
    if rejects_temperature(endpoint):
        out.pop("temperature", None)
    return out


def message_text(content: Any) -> str:
    """Plain text of a chat message's content.

    Reasoning-capable models return ``content`` as a list of parts, some of type
    ``reasoning``; only text parts belong in the answer.
    """
    if content is None:
        return ""
    if isinstance(content, str):
        return content
    if isinstance(content, Iterable) and not isinstance(content, (bytes, dict)):
        parts = []
        for part in content:
            if isinstance(part, str):
                parts.append(part)
            elif isinstance(part, dict):
                if part.get("type", "text") == "text" and "text" in part:
                    parts.append(str(part["text"]))
            else:
                parts.append(str(part))
        return "\n".join(p for p in parts if p)
    if isinstance(content, dict):
        return str(content.get("text", "")) if content.get("type", "text") == "text" else ""
    return str(content)


_compat_classes: Dict[int, type] = {}


def _compat_class(base: type) -> type:
    """ChatDatabricks subclass that omits rejected parameters and retries once after
    learning a rejection. Built lazily so test stubs of databricks_langchain still import."""
    cached = _compat_classes.get(id(base))
    if cached is not None:
        return cached

    class CompatChatDatabricks(base):  # type: ignore[misc, valid-type]
        def _prepare_inputs(self, *args, **kwargs):
            data = super()._prepare_inputs(*args, **kwargs)
            if rejects_temperature(getattr(self, "model", None)):
                data.pop("temperature", None)
            return data

        def _generate(self, *args, **kwargs):
            try:
                return super()._generate(*args, **kwargs)
            except Exception as exc:  # noqa: BLE001 -- re-raised unless a capability was learned
                if note_error(getattr(self, "model", None), exc) and rejects_temperature(
                    getattr(self, "model", None)
                ):
                    return super()._generate(*args, **kwargs)
                raise

    CompatChatDatabricks.__name__ = "CompatChatDatabricks"
    _compat_classes[id(base)] = CompatChatDatabricks
    return CompatChatDatabricks


def chat_model(endpoint: str, **kwargs: Any):
    """A ``ChatDatabricks`` for ``endpoint`` that works on Claude 5.x as well as older models.

    Accepts the same keyword arguments as ``ChatDatabricks``. ``temperature`` is still
    sent to endpoints that accept it.
    """
    from databricks_langchain import ChatDatabricks

    if not isinstance(ChatDatabricks, type):  # stubbed in unit tests
        return ChatDatabricks(endpoint=endpoint, **kwargs)
    return _compat_class(ChatDatabricks)(endpoint=endpoint, **kwargs)


def _reset_for_tests() -> None:
    _no_temperature.clear()
    _no_forced_tools.clear()
