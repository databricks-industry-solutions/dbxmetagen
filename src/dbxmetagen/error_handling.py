import time
import random
import pandas as pd

def exponential_backoff(retries, base_delay=1, max_delay=120, jitter=True, min_delay=0.0):
    """
    Exponential backoff with optional jitter.

    :param retries: Number of retries attempted.
    :param base_delay: Initial delay in seconds.
    :param max_delay: Maximum delay in seconds.
    :param jitter: Whether to add random jitter to the delay.
    :param min_delay: Floor for the delay (e.g. a server-provided Retry-After).
    :return: None
    """
    delay = min(base_delay * (2 ** retries), max_delay)
    if jitter:
        delay = delay / 2 + random.uniform(0, delay / 2)
    delay = min(max(delay, min_delay), max_delay)
    time.sleep(delay)


# HTTP statuses where resending the identical request cannot succeed.
_NON_RETRYABLE_STATUS = {400, 401, 403, 404, 422}
_NON_RETRYABLE_MARKERS = (
    "context length", "context_length", "maximum context", "too many tokens",
    "permission_denied", "permission denied", "unauthorized", "invalid api key",
    "does not exist", "endpoint_not_found", "resource_does_not_exist",
)
_RATE_LIMIT_MARKERS = ("429", "rate limit", "rate_limit", "request_limit_exceeded", "too many requests")


def _status_code(exc):
    """Best-effort HTTP status from openai/httpx/requests/langchain exceptions."""
    for obj in (exc, getattr(exc, "response", None)):
        if obj is None:
            continue
        code = getattr(obj, "status_code", None) or getattr(obj, "status", None)
        if isinstance(code, int):
            return code
    return None


def is_rate_limited(exc) -> bool:
    if _status_code(exc) == 429:
        return True
    msg = str(exc).lower()
    return any(m in msg for m in _RATE_LIMIT_MARKERS)


def is_retryable(exc) -> bool:
    """Whether resending the same LLM request might succeed.

    Not retryable: auth/permission/not-found/bad-request statuses, context-length
    errors, and structured-output truncation (the identical prompt hits the
    identical max_tokens limit). Everything else -- 429, 5xx, timeouts, connection
    resets, empty responses, unknown errors -- is retryable, which preserves the
    old behaviour for anything we can't classify.
    """
    # Imported lazily: chat_client pulls in openai/langchain at import time.
    try:
        from dbxmetagen.chat_client import StructuredTruncationError
        if isinstance(exc, StructuredTruncationError):
            return False
    except Exception:  # noqa: BLE001 -- classification must never raise
        pass
    # Response validation failures are per-response; their message embeds the
    # LLM's output, which must not be matched against the markers below.
    try:
        from pydantic import ValidationError
        if isinstance(exc, ValidationError):
            return True
    except ImportError:
        pass
    if is_rate_limited(exc):
        return True
    code = _status_code(exc)
    if code in _NON_RETRYABLE_STATUS:
        return False
    msg = str(exc).lower()
    return not any(m in msg for m in _NON_RETRYABLE_MARKERS)


def retry_after_seconds(exc, default=0.0, cap=60.0) -> float:
    """Server-requested wait from a Retry-After header, if one is reachable."""
    resp = getattr(exc, "response", None)
    headers = getattr(resp, "headers", None) or {}
    try:
        value = headers.get("retry-after") or headers.get("Retry-After")
        if value is not None:
            return min(float(value), cap)
    except (TypeError, ValueError, AttributeError):
        pass
    return default


def backoff_for(exc, retries):
    """Sleep before retry `retries`; rate limits wait longer and honour Retry-After."""
    if is_rate_limited(exc):
        exponential_backoff(
            retries, base_delay=2, max_delay=60, min_delay=retry_after_seconds(exc),
        )
    else:
        exponential_backoff(retries)


def validate_csv(csv_path: str) -> bool:
    """
    Validates the CSV to ensure that a catalog is never given without a schema and a schema name never given without a table name.

    Args:
        csv_path (str): The path to the CSV file.

    Returns:
        bool: True if the CSV is valid, False otherwise.
    """
    csv_df = pd.read_csv(csv_path)

    for index, row in csv_df.iterrows():
        if row['catalog'] and not row['schema']:
            print(f"Invalid row at index {index}: Catalog is given without a schema.")
            return False
        if row['schema'] and not row['table']:
            print(f"Invalid row at index {index}: Schema is given without a table name.")
            return False

    return True
