# ra_io

One audio callback on PipeWire, ALSA and (output only) CoreAudio. Apache-2.0.

```rust
let stream = ra_io::open(ra_io::Config::default(), |_input, out| out.fill(0.0))?;
println!("{:?} {:?}", stream.info(), stream.stats()); // granted block size, latency, xruns
```

`Config::on_audio_thread` is where `ra_rt` goes: this crate sets no priority and no denormal mode.
Linux needs the libpipewire-0.3 and ALSA development headers and libclang (for the bindings).
The PipeWire backend needs libpipewire **0.3.65 or newer** (Ubuntu 24.04, Fedora, Arch: yes; Ubuntu 22.04 ships 0.3.48: no).
On an older one build ALSA only: `ra_io = { version = "0.1", default-features = false }`. `Backend::Auto` then uses ALSA.

## Not here yet

MIDI, device listing, hot-plug, CoreAudio input and device choice, WASAPI. ALSA does not fall back
when a running PipeWire server refuses the stream; `Backend::Auto` only falls back with no server.
