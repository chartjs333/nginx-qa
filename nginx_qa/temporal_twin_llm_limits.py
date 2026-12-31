"""Bounded local model review resource policy; no decision or fallback logic."""
import urllib.error

# The previous 180s socket limit could interrupt CPU-only inference before
# the enclosing stage deadline, causing the same review to restart repeatedly.
# Allow longer individual calls while retaining a finite qualification budget.
REVIEW_CALL_SECONDS = 300
REVIEW_STAGE_SECONDS = 3 * REVIEW_CALL_SECONDS + 120
REVIEW_CONTEXTS = (8192, 16384, 32768)
REVIEW_CONTEXT_RESERVE = 2048


def review_context(wire_bytes):
    """Use a conservative byte-based bound plus chat-template/output reserve.

    All approved models use byte-capable tokenizers. The encoded wire request
    also includes the JSON framing and schema, so this is deliberately much
    larger than a token estimate. Keep the existing 32K ceiling for large
    requests, rather than allocating the maximum KV cache for every stage.
    """
    if type(wire_bytes) is not int or wire_bytes < 0:
        raise ValueError("invalid review request size")
    for size in REVIEW_CONTEXTS:
        if wire_bytes + REVIEW_CONTEXT_RESERVE <= size:
            return size
    raise ValueError("review context limit exceeded")


def transport_failure(exc, elapsed, wire_bytes, context):
    """Classify transport failures without exposing URL, body or exception text."""
    status = exc.code if isinstance(exc, urllib.error.HTTPError) else None
    reason = exc.reason if isinstance(exc, urllib.error.URLError) else exc
    if type(status) is int and 100 <= status <= 599:
        kind = "HTTP"
    elif isinstance(reason, TimeoutError):
        kind = "TIMEOUT"
    elif isinstance(reason, ConnectionError):
        kind = "CONNECTION"
    else:
        kind = "NETWORK"
    return {"kind": kind, "http_status": status if kind == "HTTP" else None,
            "elapsed_seconds": max(0, min(86400, int(elapsed))),
            "request_bytes": wire_bytes, "context_tokens": context,
            "socket_timeout_seconds": REVIEW_CALL_SECONDS}


def safe_transport_failure(value):
    """Return only the fixed bounded diagnostic fields for the CI report."""
    if not isinstance(value, dict):
        return None
    kind = value.get("kind")
    if kind not in ("HTTP", "TIMEOUT", "CONNECTION", "NETWORK"):
        return None
    status = value.get("http_status")
    if kind == "HTTP":
        if type(status) is not int or not 100 <= status <= 599:
            return None
    elif status is not None:
        return None
    elapsed = value.get("elapsed_seconds")
    wire = value.get("request_bytes")
    context = value.get("context_tokens")
    if (type(elapsed) is not int or not 0 <= elapsed <= 86400
            or type(wire) is not int or not 0 <= wire <= 24576
            or type(context) is not int or context not in REVIEW_CONTEXTS
            or value.get("socket_timeout_seconds") != REVIEW_CALL_SECONDS):
        return None
    return {"kind": kind, "http_status": status, "elapsed_seconds": elapsed,
            "request_bytes": wire, "context_tokens": context,
            "socket_timeout_seconds": REVIEW_CALL_SECONDS}
