"""Small helpers for temporary, structured BLACS timing measurements."""

import json
import logging
import os
import sys
import time


TIMING_PREFIX = "CODEX_TIMING "


class _NoCodexTimingFilter(logging.Filter):
    """Drop CODEX_TIMING records, without touching their level.

    setup_logging('BLACS') (called by every worker subprocess, and by the
    main BLACS process) attaches a StreamHandler(sys.stdout) at INFO level so
    the user sees INFO+ messages in the console/terminal. For worker
    subprocesses specifically, that stdout is captured by zprocess's
    output-redirection and rendered in the GUI's OutputBox widget on the Qt
    main thread -- every CODEX_TIMING log_event() call was therefore also
    being rendered to the GUI terminal, a real (measured) main-thread cost
    that only exists because of this instrumentation. This filter keeps
    CODEX_TIMING records flowing to the file-based/zlog handler (unaffected,
    since filters are per-handler) while dropping them only where they'd
    otherwise reach a console/terminal.
    """

    def filter(self, record):
        return TIMING_PREFIX not in record.getMessage()


def install_no_codex_timing_stdout_filter(logger):
    """Attach _NoCodexTimingFilter to any of this logger's handlers that
    write to a console/terminal (StreamHandler on stdout/stderr), so
    CODEX_TIMING records stop leaking into worker-stdout-forwarding (e.g. the
    GUI's OutputBox) or the main process's own console. Safe to call multiple
    times; safe if no such handler exists yet."""
    for handler in logger.handlers:
        if isinstance(handler, logging.StreamHandler) and getattr(handler, 'stream', None) in (sys.stdout, sys.stderr):
            if not any(isinstance(f, _NoCodexTimingFilter) for f in handler.filters):
                handler.addFilter(_NoCodexTimingFilter())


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
    # CODEX CHANGE: reverted the earlier DEBUG-level experiment -- the zlog
    # server itself turned out to drop DEBUG-level records (not just a
    # client-side handler.setLevel() setting), so nothing was reaching
    # BLACS.log at all. Back to INFO; the stdout/OutputBox leak is instead
    # blocked with a Filter installed on the stdout handler (see
    # install_no_codex_timing_stdout_filter in tab_base_classes.py/__main__.py).
    logger.info("%s%s", TIMING_PREFIX, json.dumps(payload, sort_keys=True))
