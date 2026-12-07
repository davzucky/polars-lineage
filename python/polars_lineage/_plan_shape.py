"""Stream the Polars DSL without serializing its Python payloads."""

import pickle
from collections.abc import Callable
from contextvars import ContextVar
from threading import Lock
from typing import Any

_omit_payloads = ContextVar("omit_plan_payloads", default=False)
_lock = Lock()
_active = 0
_original_dumps = pickle.dumps
_patched_dumps = pickle.dumps


def _serialize_plan_shape(serialize: Callable[[Any], None], writer: Any) -> None:
    # Polars calls pickle.dumps on this thread before falling back to cloudpickle.
    # The shape reader skips these bytes, so it can use an empty payload.
    global _active, _original_dumps, _patched_dumps
    with _lock:
        if not _active:
            original = _original_dumps = pickle.dumps

            def dumps(*args: Any, **kwargs: Any) -> bytes:
                if _omit_payloads.get():
                    return b""
                return original(*args, **kwargs)

            pickle.dumps = _patched_dumps = dumps
        _active += 1

    token = _omit_payloads.set(True)
    try:
        serialize(writer)
    finally:
        _omit_payloads.reset(token)
        with _lock:
            _active -= 1
            if not _active and pickle.dumps is _patched_dumps:
                pickle.dumps = _original_dumps
