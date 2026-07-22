"""Small helpers for temporary, structured BLACS timing measurements."""

import json
import os
import time


TIMING_PREFIX = "CODEX_TIMING "


def log_event(logger, event, shot_file=None, **fields):
    """Write one wall-clock timestamp that can be compared across processes."""
    payload = {
        "event": event,
        "pid": os.getpid(),
        "run_id": os.environ.get("BLACS_TIMING_RUN_ID", "unset").strip(),
        "time_ns": time.time_ns(),
    }
    if shot_file is not None:
        payload["shot_file"] = str(shot_file)
    payload.update(fields)
    # CODEX CHANGE START: diagnostic test -- use DEBUG, not INFO. Worker
    # subprocesses call setup_logging('BLACS') themselves, which by default
    # attaches a stdout StreamHandler at terminal_level=INFO; that stdout is
    # captured by zprocess's output-redirection and pushed over zmq to the
    # GUI's OutputBox terminal widget. Every one of our own INFO-level
    # log_event() calls was therefore ALSO being rendered to the GUI terminal
    # on the main thread (socket.py:send / outputbox.py:add_text in the
    # profiler) -- a self-inflicted cost of the instrumentation itself, not
    # something present in un-instrumented BLACS. DEBUG still reaches the
    # file-based zlog handler (default level DEBUG) so nothing is lost for
    # analysis; it just skips the terminal_level=INFO stdout handler.
    logger.debug("%s%s", TIMING_PREFIX, json.dumps(payload, sort_keys=True))
    # CODEX CHANGE END
