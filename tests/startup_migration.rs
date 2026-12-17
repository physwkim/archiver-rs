use std::io::{BufRead, BufReader};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use archiver_core::registry::{Protocol, PvRegistry, PvStatus, SampleMode};
use archiver_core::types::ArchDbType;

fn config(dir: &Path) -> String {
    let tier = |name: &str, granularity: &str| {
        format!(
            "[storage.{name}]\nroot_folder = {:?}\npartition_granularity = \"{granularity}\"\nhold = 5\ngather = 3\n",
            dir.join(name)
        )
    };
    format!(
        "listen_addr = \"127.0.0.1\"\nlisten_port = 0\n\n[storage]\nregistry_path = {:?}\n{}{}{}",
        dir.join("archiver.db"),
        tier("sts", "hour"),
        tier("mts", "day"),
        tier("lts", "year"),
    )
}

fn register_paused(registry: &PvRegistry, pv: &str) {
    registry
        .import_pv(
            pv,
            ArchDbType::ScalarDouble,
            &SampleMode::Monitor,
            1,
            PvStatus::Paused,
            None,
            None,
            None,
            None,
            &[],
            None,
            Protocol::Ca,
        )
        .unwrap();
}

/// Starts the archiver on `dir` and returns it with its log lines.
fn start(dir: &Path) -> (Child, mpsc::Receiver<String>, std::thread::JoinHandle<()>) {
    let config_path = dir.join("archiver.toml");
    std::fs::write(&config_path, config(dir)).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_epics-archiver"))
        .arg(&config_path)
        .env("RUST_LOG", "info")
        .env("NO_COLOR", "1")
        .env("EPICS_CA_ADDR_LIST", "127.0.0.1")
        .env("EPICS_CA_AUTO_ADDR_LIST", "NO")
        .env("EPICS_CA_NAME_SERVERS", "")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let (tx, rx) = mpsc::channel();
    let out = child.stdout.take().unwrap();
    let err = child.stderr.take().unwrap();
    let err_tx = tx.clone();
    let reader = std::thread::spawn(move || {
        let errs = std::thread::spawn(move || {
            for line in BufReader::new(err).lines().map_while(Result::ok) {
                let _ = err_tx.send(line);
            }
        });
        for line in BufReader::new(out).lines().map_while(Result::ok) {
            let _ = tx.send(line);
        }
        errs.join().unwrap();
    });
    (child, rx, reader)
}

#[test]
fn startup_moves_a_dashed_pvs_partitions_to_its_java_key() {
    let dir = tempfile::tempdir().unwrap();
    register_paused(
        &PvRegistry::open(&dir.path().join("archiver.db")).unwrap(),
        "RING-DCCT",
    );
    let lts = dir.path().join("lts");
    std::fs::create_dir_all(&lts).unwrap();
    std::fs::write(lts.join("RING-DCCT:2026.pb"), b"partition").unwrap();

    let (mut child, rx, reader) = start(dir.path());
    let mut log = Vec::new();
    loop {
        let line = rx
            .recv_timeout(Duration::from_secs(30))
            .unwrap_or_else(|_| panic!("archiver did not start; log:\n{}", log.join("\n")));
        let ready = line.contains("REST API listening");
        log.push(line);
        if ready {
            break;
        }
    }
    // SAFETY: plain kill(2) on the child we spawned.
    assert_eq!(unsafe { libc::kill(child.id() as i32, libc::SIGTERM) }, 0);
    child.wait().unwrap();
    reader.join().unwrap();

    assert_eq!(
        std::fs::read(lts.join("RING/DCCT:2026.pb")).unwrap(),
        b"partition"
    );
    assert!(!lts.join("RING-DCCT:2026.pb").exists());
}

#[test]
fn startup_refuses_two_pvs_with_one_storage_key() {
    let dir = tempfile::tempdir().unwrap();
    let db = dir.path().join("archiver.db");
    register_paused(&PvRegistry::open(&db).unwrap(), "RING:DCCT");
    // Registered before the registry refused shared keys.
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute(
            "INSERT INTO pv_info (pv_name, dbr_type, status, created_at, updated_at)
             SELECT 'RING-DCCT', dbr_type, status, created_at, updated_at
             FROM pv_info WHERE pv_name = 'RING:DCCT'",
            [],
        )
        .unwrap();
    let lts = dir.path().join("lts");
    std::fs::create_dir_all(&lts).unwrap();
    std::fs::write(lts.join("RING-DCCT:2026.pb"), b"partition").unwrap();

    let (mut child, rx, reader) = start(dir.path());
    let mut log = Vec::new();
    let listening = loop {
        match rx.recv_timeout(Duration::from_secs(30)) {
            Ok(line) => {
                let ready = line.contains("REST API listening");
                log.push(line);
                if ready {
                    break true;
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break false,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                panic!(
                    "archiver neither exited nor listened; log:\n{}",
                    log.join("\n")
                )
            }
        }
    };
    if listening {
        child.kill().unwrap();
    }
    let status = child.wait().unwrap();
    reader.join().unwrap();
    assert!(!listening, "archiver started; log:\n{}", log.join("\n"));
    assert!(!status.success(), "log:\n{}", log.join("\n"));
    assert!(
        log.iter()
            .any(|l| l.contains("RING-DCCT") && l.contains("share a storage key")),
        "log:\n{}",
        log.join("\n")
    );
    assert!(lts.join("RING-DCCT:2026.pb").exists());
}
