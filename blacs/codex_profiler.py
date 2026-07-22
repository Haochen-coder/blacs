"""Diagnostic-only statistical (sampling) profiler.

Periodically snapshots every live thread's current call stack via
sys._current_frames() and tallies which (thread, file, function, line) shows
up, without instrumenting any specific call site. Used to find out what the
main/GUI thread and each Tab.mainloop thread are actually executing when they
are slow, as an alternative to guessing which single line is the culprit.
"""

import logging
import os
import sys
import threading
import time
from collections import Counter

_logger = logging.getLogger('BLACS.codex_profiler')

_counts = Counter()
_samples_taken = 0
_lock = threading.Lock()


def _sample_once():
    global _samples_taken
    frames = sys._current_frames()
    names_by_ident = {t.ident: t.name for t in threading.enumerate()}
    with _lock:
        _samples_taken += 1
        for ident, frame in frames.items():
            thread_name = names_by_ident.get(ident, 'unknown-%s' % ident)
            if frame is None:
                continue
            code = frame.f_code
            filename = os.path.basename(code.co_filename)
            key = (thread_name, filename, code.co_name, frame.f_lineno)
            _counts[key] += 1


def _dump():
    with _lock:
        total = _samples_taken
        top_by_thread = {}
        for (thread_name, filename, funcname, lineno), count in _counts.items():
            top_by_thread.setdefault(thread_name, []).append((count, filename, funcname, lineno))
    _logger.info('CODEX_PROFILE_DUMP samples=%d', total)
    for thread_name, entries in top_by_thread.items():
        entries.sort(reverse=True)
        _logger.info('CODEX_PROFILE thread=%s top=%s', thread_name,
                      [(c, f, fn, ln) for c, f, fn, ln in entries[:15]])


def _run(interval_s, dump_interval_s):
    last_dump = time.time()
    while True:
        _sample_once()
        time.sleep(interval_s)
        now = time.time()
        if now - last_dump >= dump_interval_s:
            _dump()
            last_dump = now


def start(interval_s=0.002, dump_interval_s=5.0):
    """Start the background sampling thread. Call once, at BLACS startup."""
    thread = threading.Thread(target=_run, args=(interval_s, dump_interval_s), name='codex-profiler', daemon=True)
    thread.start()
    return thread
