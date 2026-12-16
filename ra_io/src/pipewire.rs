// SPDX-License-Identifier: Apache-2.0
//! Native PipeWire: `pw_stream`s processed on PipeWire's realtime data thread.
//! Duplex is two streams in one node group, so they run in the same graph cycle.
use crate::duplex::{Capture, Ring};
use crate::{Config, Runner, MAX_FRAMES};
use ::pipewire as pw;
use pw::properties::properties;
use pw::spa;
use pw::stream::{StreamBox, StreamFlags, StreamState};
use spa::param::audio::{AudioFormat, AudioInfoRaw, MAX_CHANNELS};
use spa::pod::Pod;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{mpsc, Arc};
use std::time::Duration;

struct Handle {
    quit: pw::channel::Sender<()>,
    thread: Option<std::thread::JoinHandle<()>>,
}
impl Drop for Handle {
    fn drop(&mut self) {
        let _ = self.quit.send(());
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Is there a PipeWire server to talk to?
pub(crate) fn available() -> bool {
    pw::init();
    let Ok(mainloop) = pw::main_loop::MainLoopRc::new(None) else { return false };
    let Ok(context) = pw::context::ContextRc::new(&mainloop, None) else { return false };
    context.connect_rc(None).is_ok()
}

pub(crate) fn start(cfg: &Config, runner: Runner) -> Result<Box<dyn std::any::Any>, String> {
    let c = Setup {
        name: cfg.name.clone(),
        device: cfg.device.clone(),
        input_device: cfg.input_device.clone(),
        rate: cfg.sample_rate,
        frames: cfg.frames,
        outputs: cfg.outputs as usize,
        inputs: cfg.inputs as usize,
    };
    if c.outputs > MAX_CHANNELS || c.inputs > MAX_CHANNELS {
        return Err("too many channels".into());
    }
    let (quit, quit_rx) = pw::channel::channel::<()>();
    let (ready_tx, ready_rx) = mpsc::channel::<Result<(), String>>();
    let thread = std::thread::Builder::new()
        .name(format!("{}-pw", c.name))
        .spawn(move || {
            if let Err(e) = main_loop(c, runner, quit_rx, &ready_tx) {
                let _ = ready_tx.send(Err(format!("PipeWire: {e}")));
            }
        })
        .map_err(|e| e.to_string())?;
    let handle = Handle { quit, thread: Some(thread) };
    // Ready once every stream is running on its device; a device that is not there is an error.
    for _ in 0..1 + (cfg.inputs > 0) as usize {
        ready_rx.recv_timeout(Duration::from_secs(5)).map_err(|_| "PipeWire: streams did not start".to_string())??;
    }
    Ok(Box::new(handle))
}

struct Setup {
    name: String,
    device: Option<String>,
    input_device: Option<String>,
    rate: u32,
    frames: u32,
    outputs: usize,
    inputs: usize,
}

/// Graph clock bookkeeping for the playback stream.
struct Play {
    runner: Runner,
    position: *const spa::sys::spa_io_position,
    last: Option<(u64, u64, u64)>, // clock position, duration, driver xrun total
    capture: Capture,
}

fn format_pod(rate: u32, channels: usize) -> Result<Vec<u8>, pw::Error> {
    let mut info = AudioInfoRaw::new();
    info.set_format(AudioFormat::F32LE);
    info.set_rate(rate);
    info.set_channels(channels as u32);
    let mut position = [0; MAX_CHANNELS];
    // Wider than stereo: AUX on every channel, so channel n is device channel n. A mix such as
    // FL,FR,AUX0,AUX1 makes PipeWire's channel mixer match by name against a pro-audio node
    // (AUX0..): AUX0 lands on device channel 3 and FL / FR on nothing (silent iD4 loop, 2026-12-10).
    // Against a FL,FR node AUX channels still go across by index.
    match channels {
        1 => position[0] = spa::sys::SPA_AUDIO_CHANNEL_MONO,
        2 => position[..2].copy_from_slice(&[spa::sys::SPA_AUDIO_CHANNEL_FL, spa::sys::SPA_AUDIO_CHANNEL_FR]),
        _ => position.iter_mut().take(channels).enumerate().for_each(|(i, p)| *p = spa::sys::SPA_AUDIO_CHANNEL_AUX0 + i as u32),
    }
    info.set_position(position);
    let object = spa::pod::Object {
        type_: spa::sys::SPA_TYPE_OBJECT_Format,
        id: spa::sys::SPA_PARAM_EnumFormat,
        properties: info.into(),
    };
    spa::pod::serialize::PodSerializer::serialize(
        std::io::Cursor::new(Vec::new()),
        &spa::pod::Value::Object(object),
    )
    .map(|r| r.0.into_inner())
    .map_err(|_| pw::Error::CreationFailed)
}

fn props(c: &Setup, category: &str) -> pw::properties::PropertiesBox {
    let mut p = properties! {
        *pw::keys::MEDIA_TYPE => "Audio",
        *pw::keys::MEDIA_CATEGORY => category,
        *pw::keys::MEDIA_ROLE => "Production",
        "node.latency" => format!("{}/{}", c.frames, c.rate),
        "node.rate" => format!("1/{}", c.rate),
        "node.group" => format!("{}-{}", c.name, std::process::id()),
    };
    let capture = category == "Capture";
    if let Some(d) = c.input_device.as_ref().filter(|_| capture).or(c.device.as_ref()) {
        // A named device that is missing or goes away is an error, not a quiet move to another.
        p.insert("node.dont-fallback", "true");
        match d.strip_suffix(".monitor").filter(|_| capture) {
            Some(sink) => {
                p.insert("target.object", sink);
                p.insert("stream.capture.sink", "true");
            }
            None => p.insert("target.object", d.as_str()),
        }
    }
    p
}

fn main_loop(
    c: Setup,
    runner: Runner,
    quit: pw::channel::Receiver<()>,
    ready: &mpsc::Sender<Result<(), String>>,
) -> Result<(), pw::Error> {
    pw::init();
    let mainloop = pw::main_loop::MainLoopRc::new(None)?;
    let context = pw::context::ContextRc::new(&mainloop, None)?;
    let core = context.connect_rc(None)?;
    let weak = mainloop.downgrade();
    let _quit = quit.attach(mainloop.loop_(), move |()| {
        if let Some(m) = weak.upgrade() {
            m.quit();
        }
    });
    let mut flags = StreamFlags::AUTOCONNECT | StreamFlags::MAP_BUFFERS | StreamFlags::RT_PROCESS;
    if c.device.is_some() || c.input_device.is_some() {
        flags |= StreamFlags::DONT_RECONNECT;
    }
    let shared = runner.shared.clone();
    // ponytail: input needs two quanta in the ring, so a quantum over 4 * MAX_FRAMES is an xrun
    // every cycle with silent input; raise the size if PipeWire runs that large.
    let captured = Arc::new(Ring::new(8 * MAX_FRAMES * c.inputs, c.inputs));
    // Each stream reports once: running (Streaming; Paused comes before the target is looked up)
    // or failed. After that, an error or an unlink sets `failed`.
    let watch = |what: &'static str| {
        let (ready, failed) = (ready.clone(), shared.clone());
        let mut linked = false;
        move |_: &pw::stream::Stream, new: StreamState| match new {
            StreamState::Streaming if !linked => {
                linked = true;
                let _ = ready.send(Ok(()));
            }
            StreamState::Error(e) => {
                eprintln!("ra_io: PipeWire {what} stream error: {e}");
                let _ = ready.send(Err(format!("PipeWire {what}: {e}")));
                failed.failed.store(true, Relaxed);
            }
            StreamState::Unconnected if linked => {
                eprintln!("ra_io: PipeWire {what} stream lost its device");
                failed.failed.store(true, Relaxed);
            }
            _ => {}
        }
    };

    let capture = if c.inputs > 0 { Some(StreamBox::new(&core, &c.name, props(&c, "Capture"))?) } else { None };
    let _cap_listener = match &capture {
        Some(stream) => {
            let mut state = watch("capture");
            let l = stream
                .add_local_listener_with_user_data(captured.clone())
                .state_changed(move |s, _, _, new| state(s, new))
                .process(move |stream, ring| {
                    let Some(mut buffer) = stream.dequeue_buffer() else { return };
                    let Some(data) = buffer.datas_mut().first_mut() else { return };
                    let (offset, size) = (data.chunk().offset() as usize, data.chunk().size() as usize);
                    let Some(bytes) = data.data() else { return };
                    let Some(bytes) = bytes.get(offset..offset + size) else { return };
                    ring.push(bytes.chunks_exact(4).map(|s| f32::from_le_bytes(s.try_into().unwrap())));
                })
                .register()?;
            let pod = format_pod(c.rate, c.inputs)?;
            let mut params = [Pod::from_bytes(&pod).ok_or(pw::Error::CreationFailed)?];
            stream.connect(spa::utils::Direction::Input, None, flags, &mut params)?;
            Some(l)
        }
        None => None,
    };

    let playback = StreamBox::new(&core, &c.name, props(&c, "Playback"))?;
    let data = Play {
        runner,
        position: std::ptr::null(),
        last: None,
        capture: Capture::new(captured),
    };
    let (ch_out, rate) = (c.outputs, c.rate);
    let mut state = watch("playback");
    let _listener = playback
        .add_local_listener_with_user_data(data)
        .state_changed(move |s, _, _, new| state(s, new))
        .io_changed(|_, d, id, area, size| {
            if id == spa::sys::SPA_IO_Position {
                let ok = size as usize >= std::mem::size_of::<spa::sys::spa_io_position>();
                d.position = if ok { area.cast() } else { std::ptr::null() };
                d.last = None;
            }
        })
        .process(move |stream, d| {
            // SAFETY: PipeWire keeps the area mapped until the next io_changed.
            let clock = unsafe { d.position.as_ref() }.map(|p| p.clock);
            if let Some(k) = clock {
                if let Some((pos, dur, xrun)) = d.last {
                    // A cycle we were not run in, or the driver reporting its own xrun.
                    if k.position != pos + dur || k.xrun != xrun {
                        d.runner.shared.xruns.fetch_add(1, Relaxed);
                    }
                }
                d.last = Some((k.position, k.duration, k.xrun));
            }
            // SAFETY: the raw buffer is queued back before returning.
            let raw = unsafe { stream.dequeue_raw_buffer() };
            if raw.is_null() {
                d.runner.shared.xruns.fetch_add(1, Relaxed);
                return;
            }
            unsafe {
                let spa_buf = (*raw).buffer;
                let data = &mut *(*spa_buf).datas;
                if (*spa_buf).n_datas > 0 && !data.data.is_null() {
                    let stride = 4 * ch_out;
                    let mut frames = data.maxsize as usize / stride;
                    if (*raw).requested > 0 {
                        frames = frames.min((*raw).requested as usize);
                    }
                    let out = std::slice::from_raw_parts_mut(data.data.cast::<f32>(), frames * ch_out);
                    if d.capture.play(&mut d.runner, out, frames) {
                        d.runner.shared.xruns.fetch_add(1, Relaxed);
                    }
                    let chunk = &mut *data.chunk;
                    chunk.offset = 0;
                    chunk.stride = stride as i32;
                    chunk.size = (frames * stride) as u32;
                }
                let mut t: pw::sys::pw_time = std::mem::zeroed();
                if pw::sys::pw_stream_get_time_n(stream.as_raw_ptr(), &mut t, std::mem::size_of_val(&t)) == 0
                    && t.rate.denom != 0
                {
                    let delay = t.delay.max(0) as u64 * t.rate.num as u64 * rate as u64 / t.rate.denom as u64;
                    d.runner.shared.latency.store((delay + t.buffered) as u32, Relaxed);
                }
                stream.queue_raw_buffer(raw);
            }
        })
        .register()?;
    let pod = format_pod(c.rate, c.outputs)?;
    let mut params = [Pod::from_bytes(&pod).ok_or(pw::Error::CreationFailed)?];
    playback.connect(spa::utils::Direction::Output, None, flags, &mut params)?;

    mainloop.run();
    Ok(())
}
