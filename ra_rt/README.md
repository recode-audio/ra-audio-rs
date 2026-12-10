# ra_rt

Realtime setup for audio programs, and `ra-studio-check`, which says what on a machine works against
low-latency audio. Linux first; macOS and Windows build the same API. Apache-2.0.

## It reports. It never kills.

The studio check lists what competes for the CPU. It never stops, kills, freezes or re-prioritizes
another process, and never changes a system setting. The library only changes the thread or process
that calls it. What to do about a finding is the user's call.

## The check

```bash
cargo run --release -p ra_rt --bin ra-studio-check
```

JSON: `format` (1), `os`, `arch`, `logical_cpus`, `dsp_workers`, `realtime` (did this user get a
realtime thread and a memory lock), `kernel`, `power`, `competing` (processes over 10 % of a cpu) and
`findings`, the same things in plain sentences. An empty `findings` means nothing was found.

Linux reads: rtprio and memlock limits, PREEMPT_RT, `threadirqs` and the IRQ threads, `isolcpus` /
`nohz_full`, CPU governor and energy preference, battery, USB audio autosuspend.
macOS reads: Spotlight indexing, Time Machine, Low Power Mode, battery, the output device's workgroup.
Windows reads: the power plan.

## The library

| Call | What it does |
|---|---|
| `flush_denormals()` | FTZ / DAZ (x86) or FZ (ARM) on this thread |
| `promote_callback(block, rate)` | Linux SCHED_FIFO 79, macOS time-constraint, Windows MMCSS |
| `current_priority`, `worker_priority_for`, `set_priority` | Linux DSP workers: min(callback - 2, 49), normal under an offline render |
| `default_workers()` | worker threads to start |
| `lock_memory(slice)` | mlock / VirtualLock until dropped |
| `latency_critical(why)` | macOS: no App Nap or timer coalescing while held |
| `device_workgroup`, `join_workgroup`, `Workgroup` | macOS: Core Audio workgroup (released on drop) |

## Check

```bash
cargo test -p ra_rt
```
