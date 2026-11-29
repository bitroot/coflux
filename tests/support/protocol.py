import json
from pathlib import Path

_VERSION_FILE = Path(__file__).resolve().parents[2] / "VERSION"


def _default_api_version() -> str:
    """Derive the API version from the VERSION file (same logic as the CLI and adapter)."""
    text = _VERSION_FILE.read_text().strip().removesuffix("-dev")
    parts = text.split(".")
    if len(parts) >= 2:
        major = int(parts[0])
        minor = int(parts[1])
        if major == 0:
            return f"0.{minor}"
        return str(major)
    return text


def encode_message(msg: dict) -> bytes:
    return json.dumps(msg, separators=(",", ":")).encode() + b"\n"


def decode_message(line: bytes) -> dict:
    return json.loads(line)


def ready_message(version=None) -> dict:
    if version is None:
        version = _default_api_version()
    return {"method": "ready", "params": {"version": version}}


def execution_result(execution_id, value=None, format="json"):
    result = None
    if value is not None:
        result = {"type": "inline", "format": format, "value": value}
    return {
        "method": "execution_result",
        "params": {"execution_id": execution_id, "result": result},
    }


def execution_error(execution_id, error_type, message, traceback="", retryable=None):
    error = {"type": error_type, "message": message}
    if traceback:
        error["traceback"] = traceback
    if retryable is not None:
        error["retryable"] = retryable
    return {
        "method": "execution_error",
        "params": {"execution_id": execution_id, "error": error},
    }


def submit_execution_request(
    request_id,
    execution_id,
    module,
    target,
    arguments,
    *,
    type=None,
    cache=None,
    memo=None,
    group_id=None,
    delay=None,
    retries=None,
    requires=None,
    defer_config=None,
    concurrency_config=None,
    recurrent=False,
    wait_for=None,
    timeout=0,
):
    params = {
        "execution_id": execution_id,
        "module": module,
        "target": target,
        "arguments": arguments,
    }
    if type is not None:
        params["type"] = type
    if cache is not None:
        params["cache"] = cache
    if memo is not None:
        params["memo"] = memo
    if group_id is not None:
        params["group_id"] = group_id
    if delay is not None:
        params["delay_ms"] = delay
    if retries is not None:
        params["retries"] = retries
    if requires is not None:
        params["requires"] = requires
    if defer_config is not None:
        params["defer"] = defer_config
    if concurrency_config is not None:
        params["concurrency"] = concurrency_config
    if recurrent:
        params["recurrent"] = True
    if wait_for is not None:
        params["wait_for"] = wait_for
    if timeout:
        params["timeout_ms"] = timeout
    return {"id": request_id, "method": "submit_execution", "params": params}


def select_request(
    request_id,
    execution_id,
    handles,
    timeout_ms=None,
    suspend=True,
    cancel_remaining=False,
):
    """Build a select request.

    handles is a list of dicts like ``{"type": "execution"|"input", "id": "..."}``.
    """
    params = {
        "execution_id": execution_id,
        "handles": handles,
        "suspend": suspend,
    }
    if timeout_ms is not None:
        params["timeout_ms"] = timeout_ms
    if cancel_remaining:
        params["cancel_remaining"] = cancel_remaining
    return {
        "id": request_id,
        "method": "select",
        "params": params,
    }


def execution_handle(execution_id):
    return {"type": "execution", "id": execution_id}


def input_handle(input_id):
    return {"type": "input", "id": input_id}


def catalog_handle(path, number=None):
    """A select handle that resolves with the first version at ``path``
    numbered above ``number``, as seen from the caller's workspace — or,
    with no number, above whatever the caller can currently see."""
    handle = {"type": "catalog", "path": path}
    if number is not None:
        handle["number"] = number
    return handle


_LEVEL_MAP = {
    "debug": 0,
    "stdout": 1,
    "info": 2,
    "stderr": 3,
    "warning": 4,
    "error": 5,
}


def log_message(execution_id, level, message, values=None):
    """Send a log message.

    Level can be a string (debug, info, warning, error) or an integer
    matching the adapter protocol (0=debug, 1=stdout, 2=info, 3=stderr,
    4=warning, 5=error).

    values is an optional dict mapping placeholder keys to wire-format
    values: {"key": ["raw", data, refs]} where refs is a list of
    reference arrays processed by the worker's processLogValue.
    """
    if isinstance(level, str):
        level = _LEVEL_MAP[level]
    params = {
        "execution_id": execution_id,
        "level": level,
        "template": message,
    }
    if values is not None:
        params["values"] = values
    return {
        "method": "log",
        "params": params,
    }


def json_args(*values):
    """Build an arguments list from plain values."""
    return [{"type": "inline", "format": "json", "value": v} for v in values]


def cancel_request(request_id, execution_id, handles):
    """Build a cancel request.

    ``handles`` is a list of handle specs built via
    ``protocol.execution_handle(id)`` or ``protocol.input_handle(id)``.
    """
    return {
        "id": request_id,
        "method": "cancel",
        "params": {
            "execution_id": execution_id,
            "handles": handles,
        },
    }


def suspend_request(
    request_id, execution_id, execute_after=None, stream_wait=None, catalog_wait=None
):
    """``stream_wait`` is a ``(stream_id, sequence)`` pair for a consumer
    that suspended mid-iteration: the successor is held until the stream
    reaches that sequence, or closes. ``catalog_wait`` is a path: the
    successor is held until it has a version newer than the suspending
    execution could see."""
    params = {"execution_id": execution_id}
    if execute_after is not None:
        params["execute_after"] = execute_after
    if stream_wait is not None:
        stream_id, sequence = stream_wait
        params["stream_wait"] = {"stream_id": stream_id, "sequence": sequence}
    if catalog_wait is not None:
        params["catalog_wait"] = {"path": catalog_wait}
    return {"id": request_id, "method": "suspend", "params": params}


def persist_asset_request(request_id, execution_id, paths, metadata=None):
    params = {
        "execution_id": execution_id,
        "paths": paths,
    }
    if metadata is not None:
        params["metadata"] = metadata
    return {"id": request_id, "method": "persist_asset", "params": params}


def get_asset_request(request_id, execution_id, asset_id):
    return {
        "id": request_id,
        "method": "get_asset",
        "params": {
            "execution_id": execution_id,
            "asset_id": asset_id,
        },
    }


def inline_value(value, references=None):
    """A value in the adapter's wire form: encoded JSON data plus the
    references it points at (``["asset", id]``, ``["execution", id]``...)."""
    return {
        "type": "inline",
        "format": "json",
        "value": value,
        "references": references or [],
    }


def asset_value(asset_id):
    """A value that is just an asset: one reference, pointed at."""
    return inline_value({"type": "ref", "index": 0}, [["asset", asset_id]])


def catalog_publish_request(request_id, execution_id, path, value):
    """``value`` is in the adapter's wire form (see ``inline_value``)."""
    params = {"execution_id": execution_id, "path": path, "value": value}
    return {"id": request_id, "method": "catalog_publish", "params": params}


def catalog_get_request(request_id, execution_id, path, number=None):
    params = {"execution_id": execution_id, "path": path}
    if number is not None:
        params["number"] = number
    return {"id": request_id, "method": "catalog_get", "params": params}


def checkpoint_update_notification(execution_id, set_=None, reset=None):
    """Build a checkpoint delta notification.

    ``set_`` maps names to plain JSON values (wrapped here); ``reset`` lists
    names to clear.
    """
    params = {"execution_id": execution_id}
    if set_:
        params["set"] = {
            name: {"type": "inline", "format": "json", "value": value}
            for name, value in set_.items()
        }
    if reset:
        params["reset"] = list(reset)
    return {"method": "checkpoint_update", "params": params}


def flush_request(request_id, execution_id):
    """Build a flush request — responds once buffered state reaches the engine."""
    return {
        "id": request_id,
        "method": "flush",
        "params": {"execution_id": execution_id},
    }


def register_group_notification(execution_id, group_id, name=None, concurrency=None):
    """``concurrency`` caps how many of the group's children run at once;
    omitted (or 0) means no limit."""
    params = {"execution_id": execution_id, "group_id": group_id}
    if name is not None:
        params["name"] = name
    if concurrency is not None:
        params["concurrency"] = concurrency
    return {"method": "register_group", "params": params}


# --- Stream messages (producer side: adapter → engine) ---


def stream_register(execution_id, position, buffer=None, timeout_ms=None):
    """Register the execution's ``position``-th stream. A request: the
    engine replies with ``{"id", "index", "head"}`` — the stream's id,
    its index within the step (what appends and closes carry), and the
    last sequence already in it (``-1`` for a new stream, or the resume
    point when the registration continues a stream a suspended
    predecessor left paused)."""
    params = {"execution_id": execution_id, "position": position}
    if buffer is not None:
        params["buffer"] = buffer
    if timeout_ms is not None:
        params["timeout_ms"] = timeout_ms
    return {"method": "stream_register", "params": params}


def stream_id_for(execution_id, index):
    """The id of the stream at ``index`` on the step ``execution_id``
    belongs to: ``<run>:<step>_<index>``. Streams belong to steps, so
    the attempt in the execution id is dropped."""
    step_id = execution_id.rsplit(":", 1)[0]
    return f"{step_id}_{index}"


def stream_append(execution_id, index, sequence, value, format="json"):
    """Append an item to a stream. ``value`` is the raw JSON value.

    ``index`` identifies the stream within its step; ``sequence``
    identifies the item within the stream. Builds a Value wire-form
    message with an empty references list. Tests that need references
    should build the Value dict manually.
    """
    return {
        "method": "stream_append",
        "params": {
            "execution_id": execution_id,
            "index": index,
            "sequence": sequence,
            "value": {
                "type": "inline",
                "format": format,
                "value": value,
                "references": [],
            },
        },
    }


def stream_close(execution_id, index, error=None):
    """Close a stream. ``error`` is optional {type, message, traceback}."""
    params = {"execution_id": execution_id, "index": index}
    if error is not None:
        params["error"] = error
    return {"method": "stream_close", "params": params}


# --- Stream messages (consumer side: adapter → engine) ---


# Delivery window used by tests that don't care about backpressure.
# Large enough that the engine never withholds items, so tests written
# before credit-gating behave as they did.
DEFAULT_PREFETCH = 1000


def stream_subscribe(
    execution_id,
    subscription_id,
    stream_id,
    from_sequence=0,
    stride=None,
    prefetch=DEFAULT_PREFETCH,
):
    """Subscribe to a stream by its id (see ``stream_id_for``).

    ``prefetch`` bounds how many items the engine will push beyond what
    has been acknowledged via ``stream_ack``.

    (The reconnect-resume path, where the CLI restates the credit
    accounting, isn't reachable from here — the CLI builds that itself
    from its own tracking when it re-establishes a subscription.)
    """
    params = {
        "execution_id": execution_id,
        "subscription_id": subscription_id,
        "stream_id": stream_id,
        "from_sequence": from_sequence,
        "prefetch": prefetch,
    }
    if stride is not None:
        params["stride"] = stride
    return {"method": "stream_subscribe", "params": params}


def stream_ack(execution_id, subscription_id, count, sequence):
    """Report cumulative consumer progress: how many items have been
    processed, and the highest sequence among them."""
    return {
        "method": "stream_ack",
        "params": {
            "execution_id": execution_id,
            "subscription_id": subscription_id,
            "count": count,
            "sequence": sequence,
        },
    }


def stream_unsubscribe(execution_id, subscription_id):
    return {
        "method": "stream_unsubscribe",
        "params": {
            "execution_id": execution_id,
            "subscription_id": subscription_id,
        },
    }


# --- Filter builders ---


def stride(start=0, stop=None, step=1):
    return {"start": start, "stop": stop, "step": step}


def slice_stride(start, stop=None):
    """Stride equivalent to the old ``slice(start, stop)`` filter."""
    return stride(start=start, stop=stop, step=1)


def partition_stride(n, i):
    """Stride equivalent to the old ``partition(n, i)`` filter."""
    return stride(start=i, stop=None, step=n)


def submit_input_request(
    request_id,
    execution_id,
    template,
    placeholders=None,
    schema=None,
    key=None,
    title=None,
    actions=None,
    initial=None,
):
    params = {
        "execution_id": execution_id,
        "template": template,
    }
    if placeholders is not None:
        params["placeholders"] = placeholders
    if schema is not None:
        params["schema"] = schema
    if key is not None:
        params["key"] = key
    if title is not None:
        params["title"] = title
    if actions is not None:
        params["actions"] = actions
    if initial is not None:
        params["initial"] = initial
    return {"id": request_id, "method": "submit_input", "params": params}


def define_metric_notification(execution_id, key, definition=None):
    """``definition`` is as the adapter sends it: snake_case keys, any
    omitted."""
    return {
        "method": "define_metric",
        "params": {
            "execution_id": execution_id,
            "key": key,
            "definition": definition or {},
        },
    }
