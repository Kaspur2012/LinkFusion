"""Guard Qt-invoked callbacks against ending the process.

PyQt does not let an application recover from an exception raised by a
Python slot: it prints the traceback and hands the error to qFatal(),
which terminates the process on the spot (0xC0000409). Nothing above
that can catch it — not a QApplication.notify() override, not
sys.excepthook, not a try around app.exec() (verified against PyQt6
6.11: a raising slot aborts the interpreter with and without a notify()
override, whether the signal comes from a click, a delivered mouse
event or a QTimer). In a windowed build that looks like the window
vanishing mid-download, with no message.

So the guard has to sit on the Python side of the boundary, on every
method Qt calls back into. A user should never lose a download in
progress because a label was set with the wrong type.
"""

import functools
import inspect
import logging
import traceback

from PyQt6.QtWidgets import QApplication

logger = logging.getLogger(__name__)

_error_notice_shown = False


def report_internal_error() -> None:
    """Let the user know once per run that something broke, without a dialog storm."""
    global _error_notice_shown
    if _error_notice_shown:
        return
    _error_notice_shown = True
    app = QApplication.instance()
    if app is None:
        return
    for widget in app.topLevelWidgets():
        notify_user = getattr(widget, "report_internal_error", None)
        if callable(notify_user):
            try:
                notify_user()
            except Exception:
                logger.debug("Could not surface the error in the status bar",
                             exc_info=True)
            return


def safe_slot(func):
    """Run a Qt-invoked callback without letting an exception end the process."""
    label = getattr(func, "__qualname__", repr(func))

    # PyQt matches a slot to its signal by looking at the callable's signature,
    # and a (*args, **kwargs) wrapper has no useful one: it hands the slot every
    # argument the signal carries. 'clicked' emits a checked flag alongside the
    # click, so a handler written as def f(self) would be called f(self, False)
    # and die on TypeError - which the guard below then swallows, leaving the
    # button looking dead. Work out the real arity once, at import time, and
    # trim to it.
    try:
        _params = list(inspect.signature(func).parameters.values())
    except (TypeError, ValueError):          # builtins, C functions
        _params = None
    _variadic = _params is None or any(p.kind is p.VAR_POSITIONAL for p in _params)
    _max_positional = None if _variadic else len(_params)

    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        try:
            if _max_positional is not None and len(args) > _max_positional:
                args = args[:_max_positional]
            return func(*args, **kwargs)
        except Exception:
            logger.error(f"Unhandled error in {label}:\n{traceback.format_exc()}")
            report_internal_error()
            return None

    wrapper.__safe_slot__ = True
    return wrapper
