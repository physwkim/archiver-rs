use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

fn config(dir: &std::path::Path) -> String {
    let tier = |name: &str, granularity: &str| {
        format!(
            "[storage.{name}]\nroot_folder = {:?}\npartition_granularity = \"{granularity}\"\nhold = 5\ngather = 3\n",
            dir.join(name)
        )
    };
    format!(
        "listen_addr = \"127.0.0.1\"\nlisten_port = 0\n\n[storage]\n{}{}{}",
        tier("sts", "hour"),
        tier("mts", "day"),
        tier("lts", "year"),
    )
}

#[test]
fn sigterm_shuts_down_through_the_drain() {
    shuts_down_through_the_drain(libc::SIGTERM, "REST API listening");
}

/// A Ctrl-C while startup is still restoring PVs drains too, rather than
/// killing the process with samples queued.
#[test]
fn sigint_during_startup_shuts_down_through_the_drain() {
    shuts_down_through_the_drain(libc::SIGINT, "PV registry opened");
}

/// Starts the archiver, sends it `signal` once it logs `at`, and checks
/// that it stops in order.
fn shuts_down_through_the_drain(signal: i32, at: &str) {
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("archiver.toml");
    std::fs::write(&config_path, config(dir.path())).unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_epics-archiver"))
        .arg(&config_path)
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .env("EPICS_CA_ADDR_LIST", "127.0.0.1")
        .env("EPICS_CA_AUTO_ADDR_LIST", "NO")
        .env("EPICS_CA_NAME_SERVERS", "")
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let (tx, rx) = mpsc::channel();
    let stdout = child.stdout.take().unwrap();
    let reader = std::thread::spawn(move || {
        for line in BufReader::new(stdout).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
    });
    let mut log = Vec::new();
    loop {
        let line = rx
            .recv_timeout(Duration::from_secs(30))
            .unwrap_or_else(|_| panic!("archiver never logged {at:?}"));
        let ready = line.contains(at);
        log.push(line);
        if ready {
            break;
        }
    }

    // SAFETY: plain kill(2) on the child we spawned.
    assert_eq!(unsafe { libc::kill(child.id() as i32, signal) }, 0);

    let status = child.wait().unwrap();
    reader.join().unwrap();
    log.extend(rx.try_iter());
    assert!(
        status.success(),
        "exit {status:?}; log:\n{}",
        log.join("\n")
    );
    assert!(
        log.iter().any(|l| l.contains("Archiver stopped")),
        "no orderly stop; log:\n{}",
        log.join("\n")
    );
}
