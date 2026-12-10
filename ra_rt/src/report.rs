// SPDX-License-Identifier: Apache-2.0
//! The studio check: what on this machine works against realtime audio. Read-only. It reads files,
//! runs query commands and tries realtime priority on a throwaway thread of its own. It takes about
//! half a second: call it at startup, never on the audio path.

use serde_json::{json, Value};

/// A process above this share of one cpu counts as competing.
#[allow(dead_code)] // no process list on Windows yet
const BUSY_PERCENT: f64 = 10.0;

/// The report. `findings` is the plain-language list (empty = nothing found); the other keys are the
/// measurements. `null` = unlimited for a limit, not available otherwise.
pub fn report() -> Value {
    let mut findings = Vec::new();
    // On a thread that ends right here, so the caller's priority is never touched.
    let granted = std::thread::spawn(|| {
        let ok = crate::promote_callback(128, 48_000.0);
        (ok, crate::current_priority())
    })
    .join()
    .unwrap_or((false, 0));
    let probe = vec![0u8; 1 << 16];
    let memlock = crate::lock_memory(&probe).is_ok();
    if !granted.0 {
        findings.push("no realtime priority allowed: audio threads run at normal priority".to_string());
    }
    if !memlock {
        findings.push("memory locking refused (memlock limit): the audio path can page-fault".to_string());
    }
    let mut out = json!({
        "format": 1,
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "logical_cpus": std::thread::available_parallelism().map_or(1, |n| n.get()),
        "dsp_workers": crate::default_workers(),
        "realtime": { "granted": granted.0, "memlock": memlock },
    });
    os(&mut out, &mut findings, granted.1);
    out["findings"] = json!(findings);
    out
}

#[allow(dead_code)]
fn sh(cmd: &str, args: &[&str]) -> String {
    std::process::Command::new(cmd)
        .args(args)
        .output()
        .map_or(String::new(), |o| String::from_utf8_lossy(&o.stdout).into_owned())
}

/// "0-2,7" -> [0, 1, 2, 7]
#[allow(dead_code)]
fn cpu_list(s: &str) -> Vec<u32> {
    s.trim()
        .split(',')
        .filter_map(|part| {
            let (a, b) = part.split_once('-').unwrap_or((part, part));
            Some(a.parse().ok()?..=b.parse().ok()?)
        })
        .flatten()
        .collect()
}

/// The value of `name=` on a kernel command line (the last one wins), "" for a bare flag.
#[allow(dead_code)]
fn boot_param<'a>(cmdline: &'a str, name: &str) -> Option<&'a str> {
    cmdline.split_whitespace().rev().find_map(|w| {
        let (k, v) = w.split_once('=').unwrap_or((w, ""));
        (k == name).then_some(v)
    })
}

/// `pmset -g`: a line of exactly "lowpowermode 1" (or "powermode 1" on some Macs).
#[allow(dead_code)]
fn low_power_mode(pmset: &str) -> bool {
    pmset.lines().any(|l| {
        let w: Vec<&str> = l.split_whitespace().collect();
        w.len() == 2 && (w[0] == "lowpowermode" || w[0] == "powermode") && w[1] == "1"
    })
}

fn competing_finding(findings: &mut Vec<String>, busy: &[(String, f64)]) {
    if !busy.is_empty() {
        let list: Vec<String> = busy.iter().map(|(n, c)| format!("{n} {c:.0}%")).collect();
        findings.push(format!("competing for the CPU: {}", list.join(", ")));
    }
}

fn busy_json(busy: &[(String, f64)]) -> Value {
    busy.iter().map(|(n, c)| json!({ "name": n, "cpu_percent": c.round() })).collect()
}

#[cfg(target_os = "macos")]
fn os(out: &mut Value, findings: &mut Vec<String>, _priority: i32) {
    let me = std::process::id().to_string();
    let mut spotlight = 0.0;
    let mut busy = Vec::new();
    for l in sh("ps", &["-Aro", "pid=,%cpu=,comm="]).lines() {
        let mut w = l.split_whitespace();
        let (Some(pid), Some(cpu)) = (w.next(), w.next().and_then(|c| c.parse::<f64>().ok())) else { continue };
        let path = w.collect::<Vec<_>>().join(" ");
        let name = path.rsplit('/').next().unwrap_or("").to_string();
        // Indexing is always "enabled"; what competes is mds_stores / mdworker actually busy.
        if name.starts_with("mds_stores") || name.starts_with("mdworker") {
            spotlight += cpu;
        }
        if cpu > BUSY_PERCENT && pid != me && name != "ps" {
            busy.push((name, cpu));
        }
    }
    busy.truncate(8);
    let time_machine = sh("tmutil", &["status"]).contains("Running = 1");
    let low_power = low_power_mode(&sh("pmset", &["-g"]));
    let on_battery = sh("pmset", &["-g", "ps"]).contains("'Battery Power'");
    if spotlight > BUSY_PERCENT {
        findings.push(format!("Spotlight is indexing ({spotlight:.0}% CPU in mds_stores / mdworker)"));
    }
    if time_machine {
        findings.push("Time Machine backup is running".into());
    }
    if low_power {
        findings.push("Low Power Mode is on".into());
    }
    if on_battery {
        findings.push("running on battery".into());
    }
    competing_finding(findings, &busy);
    out["kernel"] = json!({ "release": sh("uname", &["-r"]).trim() });
    out["power"] = json!({ "low_power_mode": low_power, "on_battery": on_battery });
    out["realtime"]["workgroup"] = json!(crate::device_workgroup().is_some());
    out["competing"] = busy_json(&busy);
    out["time_machine_running"] = json!(time_machine);
}

#[cfg(target_os = "linux")]
fn os(out: &mut Value, findings: &mut Vec<String>, priority: i32) {
    use std::collections::{BTreeMap, BTreeSet};
    use std::fs;
    let read = |p: &str| fs::read_to_string(p).map(|s| s.trim().to_string()).unwrap_or_default();

    out["realtime"]["callback_priority"] = json!(priority);
    out["realtime"]["rtprio_limit"] = json!(crate::linux::rtprio_limit());
    out["realtime"]["memlock_limit_bytes"] = json!(crate::linux::memlock_limit());
    out["physical_cores"] = json!(crate::linux::physical_cores());

    // Kernel
    let cmdline = read("/proc/cmdline");
    let preempt_rt = read("/sys/kernel/realtime") == "1" || read("/proc/sys/kernel/version").contains("PREEMPT_RT");
    let threadirqs = boot_param(&cmdline, "threadirqs").is_some();
    let isolated = cpu_list(&read("/sys/devices/system/cpu/isolated"));
    let nohz_full = cpu_list(&read("/sys/devices/system/cpu/nohz_full"));

    // Processes: IRQ threads, and cpu use over half a second.
    let sample = || -> BTreeMap<u32, (String, u64, u32)> {
        fs::read_dir("/proc")
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|e| {
                let pid: u32 = e.file_name().to_str()?.parse().ok()?;
                let stat = fs::read_to_string(e.path().join("stat")).ok()?;
                let (head, tail) = stat.rsplit_once(") ")?;
                let name = head.split_once('(')?.1.to_string();
                let f: Vec<&str> = tail.split_whitespace().collect(); // f[0] is field 3 (state)
                let ticks = f.get(11)?.parse::<u64>().ok()? + f.get(12)?.parse::<u64>().ok()?;
                Some((pid, (name, ticks, f.get(37)?.parse().ok()?)))
            })
            .collect()
    };
    let before = sample();
    let start = std::time::Instant::now();
    std::thread::sleep(std::time::Duration::from_millis(500));
    let after = sample();
    let seconds = start.elapsed().as_secs_f64();
    let mut busy: Vec<(String, f64)> = after
        .iter()
        .filter(|(pid, _)| **pid != std::process::id())
        .filter_map(|(pid, (name, ticks, _))| {
            // /proc counts in USER_HZ = 100 ticks a second, so ticks per second is percent.
            let cpu = ticks.saturating_sub(before.get(pid)?.1) as f64 / seconds;
            (cpu > BUSY_PERCENT).then(|| (name.clone(), cpu))
        })
        .collect();
    busy.sort_by(|a, b| b.1.total_cmp(&a.1));
    busy.truncate(8);
    let irqs: Vec<(&str, u32)> =
        after.values().filter(|p| p.0.starts_with("irq/")).map(|p| (p.0.as_str(), p.2)).collect();
    let irq_priorities: BTreeSet<u32> = irqs.iter().map(|i| i.1).collect();

    // Power
    let cpus: Vec<_> = fs::read_dir("/sys/devices/system/cpu").into_iter().flatten().flatten().collect();
    let each = |file: &str| -> BTreeSet<String> {
        cpus.iter()
            .filter_map(|e| fs::read_to_string(e.path().join(file)).ok())
            .map(|s| s.trim().to_string())
            .collect()
    };
    let governors = each("cpufreq/scaling_governor");
    let epp = each("cpufreq/energy_performance_preference");
    let supplies: Vec<_> = fs::read_dir("/sys/class/power_supply").into_iter().flatten().flatten().collect();
    let mains: Vec<String> = supplies
        .iter()
        .filter(|e| read(&e.path().join("type").to_string_lossy()) == "Mains")
        .map(|e| read(&e.path().join("online").to_string_lossy()))
        .collect();
    let on_battery = !mains.is_empty() && mains.iter().all(|m| m == "0");

    // USB audio devices that may autosuspend (interface class 01; its parent device holds the policy).
    let mut autosuspend = BTreeSet::new();
    for e in fs::read_dir("/sys/bus/usb/devices").into_iter().flatten().flatten() {
        if read(&e.path().join("bInterfaceClass").to_string_lossy()) != "01" {
            continue;
        }
        let name = e.file_name().to_string_lossy().into_owned();
        let device = format!("/sys/bus/usb/devices/{}", name.split(':').next().unwrap_or(""));
        if read(&format!("{device}/power/control")) == "auto" {
            let product = read(&format!("{device}/product"));
            autosuspend.insert(if product.is_empty() { device } else { product });
        }
    }

    let slow: Vec<&str> = governors.iter().map(|g| g.as_str()).filter(|g| *g != "performance").collect();
    if !slow.is_empty() {
        findings.push(format!("CPU governor is {} (not performance)", slow.join(", ")));
    }
    if !preempt_rt {
        findings.push("kernel is not PREEMPT_RT".into());
        if !threadirqs {
            findings.push("IRQ handlers are not threaded (boot with threadirqs)".into());
        }
    }
    if on_battery {
        findings.push("running on battery".into());
    }
    if !autosuspend.is_empty() {
        let list: Vec<&str> = autosuspend.iter().map(|s| s.as_str()).collect();
        findings.push(format!("USB audio may autosuspend: {}", list.join(", ")));
    }
    competing_finding(findings, &busy);

    out["kernel"] = json!({
        "release": read("/proc/sys/kernel/osrelease"),
        "preempt_rt": preempt_rt,
        "preempt_boot_param": boot_param(&cmdline, "preempt"),
        "threadirqs": threadirqs,
        "irq_threads": irqs.len(),
        "irq_thread_priorities": irq_priorities,
        "isolated_cpus": isolated,
        "nohz_full_cpus": nohz_full,
    });
    out["power"] = json!({
        "governors": governors,
        "energy_performance_preference": epp,
        "on_battery": on_battery,
        "usb_audio_autosuspend": autosuspend,
    });
    out["competing"] = busy_json(&busy);
}

#[cfg(windows)]
fn os(out: &mut Value, findings: &mut Vec<String>, _priority: i32) {
    // High performance / Ultimate Performance scheme GUIDs.
    let s = sh("powercfg", &["/getactivescheme"]).to_lowercase();
    let high = s.contains("8c5e7fda-e8bf-4a96-9a85-a6e23a8c635c") || s.contains("e9a42b02-d5df-448d-aa00-03f14749eb61");
    if !high {
        findings.push(format!("power plan is not High / Ultimate performance ({})", s.trim()));
    }
    // ponytail: no competing-process list or DPC latency on Windows yet; nothing to run it on here.
    out["power"] = json!({ "plan": s.trim(), "high_performance": high });
    let none: [(String, f64); 0] = [];
    competing_finding(findings, &none);
    out["competing"] = busy_json(&none);
}

#[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
fn os(_: &mut Value, _: &mut Vec<String>, _: i32) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parsers() {
        assert_eq!(cpu_list("0-2,7\n"), [0, 1, 2, 7]);
        assert!(cpu_list("").is_empty() && cpu_list("(null)").is_empty());
        let cmd = "root=/dev/x preempt=voluntary quiet preempt=full threadirqs";
        assert_eq!(boot_param(cmd, "preempt"), Some("full"));
        assert_eq!(boot_param(cmd, "threadirqs"), Some(""));
        assert_eq!(boot_param(cmd, "isolcpus"), None);
        assert!(low_power_mode(" standby 1\n lowpowermode         1\n"));
        assert!(!low_power_mode(" lowpowermode 0\n powernap 1\n"));
    }

    #[test]
    fn report_has_the_common_keys() {
        let r = report();
        for key in ["format", "os", "realtime", "findings"] {
            assert!(!r[key].is_null(), "{key} missing from {r}");
        }
    }
}
