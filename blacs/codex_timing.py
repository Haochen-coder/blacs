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


# CODEX CHANGE START: diagnostic-only overhead experiment (diag_instrumentation_overhead)
# Lets almost all routine per-shot timing calls be skipped, to measure how much
# the instrumentation itself costs, while never suppressing the safety-critical
# events the test harness's hardware safety gate scans for (spectrum_profile /
# spectrum_dma / spectrum_sequence / spectrum_arm -- these must always reach
# BLACS.log so the "0 unsafe events" check stays meaningful), and keeping
# 'pulseblaster_start_command_before' alive since it is the single event used
# to compute full_start_to_start_cycle_ms, the metric being compared.
_ALWAYS_LOGGED_EVENTS = frozenset({'pulseblaster_start_command_before'})
_SAFETY_CRITICAL_PREFIXES = ('spectrum_profile', 'spectrum_dma', 'spectrum_sequence', 'spectrum_arm')


def _timing_disabled():
    return os.environ.get('BLACS_CODEX_TIMING_DISABLED', '').strip().lower() in ('1', 'true', 'yes', 'on')
# CODEX CHANGE END: diagnostic-only overhead experiment


def log_event(logger, event, shot_file=None, **fields):
    """Write one wall-clock timestamp that can be compared across processes."""
    # CODEX CHANGE START: diagnostic-only overhead experiment (diag_instrumentation_overhead)
    if _timing_disabled() and event not in _ALWAYS_LOGGED_EVENTS and not event.startswith(_SAFETY_CRITICAL_PREFIXES):
        return
    # CODEX CHANGE END: diagnostic-only overhead experiment
    payload = {
        "event": event,
        "pid": os.getpid(),
        "run_id": os.environ.get("BLACS_TIMING_RUN_ID", "unset").strip(),
        "time_ns": time.time_ns(),
    }
    if shot_file is not None:
        payload["shot_file"] = str(shot_file)
    payload.update(fields)
    logger.info("%s%s", TIMING_PREFIX, json.dumps(payload, sort_keys=True))
