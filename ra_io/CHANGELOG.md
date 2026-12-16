# Changelog

## 0.1.1 (2026-12-10)
- PipeWire: a stream with more than two channels is now labelled AUX0..n. It was FL,FR,AUX0,AUX1, so against a pro-audio device (AUX channels) channels 1 and 2 reached nothing: an Audient iD4 played and recorded silence. Mono and stereo are unchanged.
- PipeWire capture: dropped frames now count as an xrun and the input re-syncs after the gap, instead of passing on stale or silent input. A quantum too large to buffer reports an xrun each cycle.
- Timing: one latency/xrun record per device period, through each backend's real chunk path (CoreAudio included).

## 0.1.0 (2026-12-09)
First release: PipeWire and ALSA backends on Linux, CoreAudio output on macOS, one `f32` interleaved callback, granted block size, latency and xrun counters.
