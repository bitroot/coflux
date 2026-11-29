from . import protocol_schema


def _target(
    module,
    name,
    type,
    parameters=None,
    *,
    retries=None,
    memo=None,
    delay=None,
    requires=None,
    timeout=None,
    streams=None,
    concurrency=None,
):
    target = {
        "module": module,
        "name": name,
        "type": type,
        # A parameter is either a name, or a dict for one carrying a default
        # (JSON-encoded, as the adapter reports it). Both optional keys are
        # always present, as a real adapter reports them.
        "parameters": [
            {
                "annotation": None,
                "default": None,
                **({"name": p} if isinstance(p, str) else p),
            }
            for p in (parameters or [])
        ],
    }
    if retries is not None:
        target["retries"] = retries
    if memo is not None:
        target["memo"] = memo
    if delay is not None:
        target["delay_ms"] = delay
    if requires is not None:
        target["requires"] = requires
    if timeout is not None:
        target["timeout_ms"] = timeout
    if streams is not None:
        target["streams"] = streams
    if concurrency is not None:
        target["concurrency"] = concurrency
    return target


def workflow(module, name, parameters=None, **kwargs):
    return _target(module, name, "workflow", parameters, **kwargs)


def task(module, name, parameters=None, **kwargs):
    return _target(module, name, "task", parameters, **kwargs)


def manifest(targets):
    """The manifest the stand-in's discovery reports, checked against the
    protocol schema so it can only claim what a real adapter could."""
    result = {"targets": targets}
    protocol_schema.check_manifest(result)
    return result
