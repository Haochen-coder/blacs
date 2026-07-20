# new-wokers external worker patch record

This branch enables the optimized BLACS `post_experiment` state for the two
workers used by the multishot timing test.

The two workers are loaded from the labscript runtime configuration, not from
this BLACS repository. Their installed locations are therefore recorded here
so the branch has an auditable and reversible description of the change.

## Active locations

- `C:\Users\RoyTest\labscript-suite\userlib\user_devices\SpectrumAWG\blacs_workers.py`
- `C:\Users\RoyTest\.conda\envs\labscript-dev\Lib\site-packages\labscript_devices\PulseBlaster_No_DDS.py`

The `base` environment is intentionally unchanged. The PulseBlaster file in
`labscript-dev` was first made independent because Conda had hard-linked it to
the corresponding file in `base`.

## Added worker methods

SpectrumAWG:

```python
def post_experiment(self):
    return True
```

PulseBlaster:

```python
def post_experiment(self):
    return self.transition_to_manual()
```

The PulseBlaster method preserves its existing end-of-shot and wait checks.
For the last queued shot, BLACS still calls `transition_to_manual()` as part of
the normal final cleanup. To revert either change, remove only its marked
`CODEX CHANGE START` through `CODEX CHANGE END` block.

## Temporary timing instrumentation

This branch also contains `blacs/codex_timing.py` and common worker timestamps
in `blacs/tab_base_classes.py`. The matching PulseBlaster timestamp block is
installed only in the `labscript-dev` environment. It records the buffered and
post-shot worker boundaries, plus the software call immediately before and
after `pb_start()`. The test parser is kept with the isolated test files.

## Timing-only Spectrum shot

The `performance_hack` branch was tested with an explicit no-output marker:

```text
codex_timing_only_no_output = True
```

The marker is stored on the HDF5 group for `spectrum_awg_808AOD`. The external
Spectrum worker reads it during `transition_to_buffered()`, calls
`hardware.stop_card()`, and returns before command parsing, profile generation,
DMA upload, sequence setup, card status queries, or card re-arming.

The isolated source, compiled shots, log parser, and results are stored at:

```text
C:\Users\RoyTest\labscript-suite\codex_tests\awg_worker_no_output_timing_20260720
```

The test shot contains only `pulseblaster_0` and `spectrum_awg_808AOD`. Its
PulseBlaster program has zero output flags in every instruction, so it never
asserts the AWG trigger line. The worker change is enclosed in marked
`CODEX CHANGE START` and `CODEX CHANGE END` blocks for removal.
