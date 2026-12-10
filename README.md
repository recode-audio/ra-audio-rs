# ra-audio-rs

Two small Rust crates from [Recode Audio](https://github.com/recode-audio) for low-latency audio on Linux (and macOS):

| Crate | What it is |
|---|---|
| [`ra_rt`](ra_rt) | Realtime setup (thread priority, denormals, memory lock, power) and **`ra-studio-check`**, a command that says what on your machine works against low-latency audio. It reports; it never kills or changes anything. |
| [`ra_io`](ra_io) | One audio callback over PipeWire, ALSA and (output only) CoreAudio, with xrun and latency counters. |

Apache-2.0. Issues are welcome; they are read and answered.

## Try the check

You need a Rust toolchain ([rustup.rs](https://rustup.rs)).

```bash
git clone https://github.com/recode-audio/ra-audio-rs
cd ra-audio-rs
cargo run --release -p ra_rt --bin ra-studio-check
```

It prints JSON. Paste it into an issue if something looks wrong.

## Build ra_io on Linux

```bash
# Debian / Ubuntu
sudo apt install libpipewire-0.3-dev libasound2-dev libclang-dev pkg-config
# Fedora
sudo dnf install pipewire-devel alsa-lib-devel clang-devel pkgconf-pkg-config
# Arch
sudo pacman -S pipewire alsa-lib clang pkgconf
```

```bash
cargo test --workspace
```

## Tested on

Fedora 44, Ubuntu 24.04, Ubuntu 22.04 (ALSA only) and macOS. See [DISTRO-RESULTS.md](DISTRO-RESULTS.md).
