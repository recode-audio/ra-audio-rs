# Distro results (2026-12-09)

Each distro was a clean root filesystem on a server (chroot), Rust stable, system libraries from the distro's own packages. "Tests" = `cargo test -p ra_rt -p ra_io`; "check" = `ra-studio-check` exit code and JSON.

| Distro | glibc | Default build (PipeWire + ALSA) | Tests | ra-studio-check |
|---|---|---|---|---|
| Fedora 44 | 2.43 | OK | pass | exit 0, sane JSON |
| Ubuntu 24.04 | 2.39 | OK | pass | exit 0 |
| Ubuntu 22.04 | 2.35 | **No**: libpipewire 0.3.48 is older than the `pipewire` crate's 0.3.65 floor | pass with `--no-default-features` (ALSA only) | runs, exit 0 |
| Arch (Omarchy, current; kernel 7.2.15) | 2.44 | OK (pipewire 1.6.9, clang 23.1.3) | pass (ra_rt 6, ra_io 1) | exit 0, sane JSON (flags: not PREEMPT_RT, a browser using a core) |

Notes
- In containers with no `/proc` or `/sys` entries the check reports "unknown" for that item and carries on; it never crashes.
- Arch was first tried in a chroot image that was only partly upgraded (libclang needed a newer glibc than the image had) and failed for that reason; the result above is from a real, current Arch machine.
- glibc floor seen working: 2.35 (Ubuntu 22.04, ALSA only).
- Ubuntu 22.04 users build with `cargo build --no-default-features` (see the ra_io README).
