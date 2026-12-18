//! 验证日志压缩、轮转、进程隔离和重启后的保留窗口

use super::*;
use std::time::SystemTime;

const ROTATION_RECORDS: usize = 3;

#[cfg(unix)]
#[test]
fn async_compression_keeps_writing_while_archive_output_is_blocked() {
    if env::var_os(CHILD_PROCESS_ENV).is_some() {
        let directory = PathBuf::from(env::var_os(LOG_DIRECTORY_ENV).unwrap());
        let mut config = logging_config(directory.clone(), true);
        config.logging.file.enabled = false;
        config.logging.oauth_recovery = false;
        config.logging.file.async_compression = true;
        config.logging.file.async_rotation = env::var(CHILD_PROCESS_ENV).unwrap() == "deferred";
        let date = chrono::Utc::now().date_naive();
        let first = directory.join(format!("{REQUEST_DUMP_LOG_FILE_PREFIX}{date}.log"));
        let last = directory.join(format!("{REQUEST_DUMP_LOG_FILE_PREFIX}{date}.4.log"));
        let fifo = first.with_extension("log.gz.tmp");
        assert!(
            Command::new("mkfifo")
                .arg(&fifo)
                .status()
                .unwrap()
                .success()
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let bundle = runtime.block_on(gateway_host::initialize(config)).unwrap();
        let health = bundle.logging_health_probe();
        // 占用发布路径，避免依赖不同系统对管道同步的处理
        let archive = first.with_extension("log.gz");
        fs::create_dir(&archive).unwrap();
        // 首卷只有一条小记录，临时归档在管道读端打开前不能写入
        tracing::info!(target: REQUEST_DUMP_LOG_TARGET, "first segment");
        let payload = "x".repeat(1024 * 1024);
        for sequence in 0..3 {
            tracing::info!(target: REQUEST_DUMP_LOG_TARGET, sequence, payload, "middle segment");
        }
        tracing::info!(target: REQUEST_DUMP_LOG_TARGET, "last segment");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let progressed = loop {
            if fs::read_to_string(&last).is_ok_and(|body| body.contains("last segment")) {
                break true;
            }
            if std::time::Instant::now() >= deadline {
                break false;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        };
        // 放行后首卷归档失败应保留原件，其余分片仍应完成归档
        let _reader = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&fifo)
            .unwrap();
        let system = bundle.system_operations();
        drop(bundle);
        let metrics = system.file_log_metrics();
        let [dump] = &metrics[..] else {
            panic!("expected only request dumps")
        };
        assert_eq!(dump.channel, "request-dump");
        assert_eq!(dump.rotation.count, 4);
        // 四次轮转和退出时的活动卷各同步一次，压缩文件不重复计数
        assert_eq!((dump.sync.count, dump.sync_failures), (5, 0));
        assert!(dump.sync.max_micros >= dump.sync.last_micros);
        assert!(dump.rotation.max_micros >= dump.rotation.last_micros);
        fs::remove_dir(archive).unwrap();
        assert!(progressed, "new segment waited for compression");
        assert!(matches!(
            runtime.block_on(health.check()),
            gateway_core::health::HealthState::Degraded(_)
        ));
        assert!(first.is_file() && last.is_file());
        for index in 1..=3 {
            assert!(
                directory
                    .join(format!(
                        "{REQUEST_DUMP_LOG_FILE_PREFIX}{date}.{index}.log.gz"
                    ))
                    .is_file()
            );
        }
        return;
    }
    for mode in ["inline", "deferred"] {
        let directory = tempfile::tempdir().unwrap();
        let output = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "logging::writer::async_compression_keeps_writing_while_archive_output_is_blocked",
                "--nocapture",
            ])
            .env(CHILD_PROCESS_ENV, mode)
            .env(LOG_DIRECTORY_ENV, directory.path())
            .env("RUST_LOG", "off")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let body = read_log_file_set(directory.path(), REQUEST_DUMP_LOG_FILE_PREFIX);
        assert_eq!(body.matches("first segment").count(), 1);
        assert_eq!(body.matches("middle segment").count(), 3);
        assert_eq!(body.matches("last segment").count(), 1);
    }
}

#[test]
fn retention_preserves_complete_dates_across_compression_rotation_and_restart() {
    if env::var_os(CHILD_PROCESS_ENV).is_some() {
        with_file_logging(
            PathBuf::from(env::var_os(LOG_DIRECTORY_ENV).unwrap()),
            false,
            || {
                let payload = "x".repeat(1024 * 1024);
                // 三条记录已跨过 1 MiB 轮转边界；保留日期的 25 个分段由下方单独构造
                for sequence in 0..ROTATION_RECORDS {
                    tracing::info!(target: APPLICATION_LOG_TARGET, sequence, payload, "retention record");
                    tracing::info!(target: OAUTH_RECOVERY_LOG_TARGET, sequence, payload, "retention record");
                }
            },
        );
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let today = chrono::Utc::now().date_naive();
    let mut retained = Vec::new();
    let mut expired = Vec::new();
    for (prefix, days) in [
        (APPLICATION_LOG_FILE_PREFIX, 7),
        (OAUTH_RECOVERY_LOG_FILE_PREFIX, 7),
    ] {
        let boundary = today - chrono::Days::new(days);
        for segment in 1..=25 {
            let path = directory
                .path()
                .join(format!("{prefix}{boundary}.{segment}.log"));
            seed_log(&path, boundary, &format!("boundary-{segment}\n"));
            retained.push(path);
        }
        let old_date = boundary - chrono::Days::new(1);
        let path = directory.path().join(format!("{prefix}{old_date}.log"));
        seed_log(&path, old_date, "expired date\n");
        expired.push(path);
        // 时区切换或恢复的文件按较近写入日期保护整个分段组
        let restored_date = old_date - chrono::Days::new(1);
        for segment in 0..=1 {
            let path = directory
                .path()
                .join(format!("{prefix}{restored_date}.{segment}.log"));
            seed_log(
                &path,
                if segment == 0 { today } else { restored_date },
                "restored date\n",
            );
            retained.push(path);
        }
    }
    let unrelated = directory.path().join("unmanaged.log");
    fs::write(&unrelated, "unmanaged\n").unwrap();
    // 归档发布前崩溃会留下原文件，也可能留下未完成的临时文件
    fs::write(
        retained[0].with_extension("log.gz.tmp"),
        "unfinished archive",
    )
    .unwrap();
    for run in 1..=2 {
        let output = Command::new(env::current_exe().unwrap())
            .args(["--exact", "logging::writer::retention_preserves_complete_dates_across_compression_rotation_and_restart"])
            .env(CHILD_PROCESS_ENV, "1").env(LOG_DIRECTORY_ENV, directory.path())
            .env("RUST_LOG", "off,logging_test_application=info").output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            retained
                .iter()
                .all(|path| path.with_extension("log.gz").exists())
        );
        assert!(
            expired
                .iter()
                .all(|path| !path.exists() && !path.with_extension("log.gz").exists())
        );
        assert!(unrelated.exists());

        for prefix in [APPLICATION_LOG_FILE_PREFIX, OAUTH_RECOVERY_LOG_FILE_PREFIX] {
            let body = read_log_file_set(directory.path(), prefix);
            let mut sequences = [0; ROTATION_RECORDS];
            let mut boundaries = std::collections::BTreeSet::new();
            for line in body.lines() {
                if let Some(segment) = line.strip_prefix("boundary-") {
                    boundaries.insert(segment.parse::<usize>().unwrap());
                } else if line.starts_with('{') {
                    #[derive(serde::Deserialize)]
                    struct Record {
                        fields: Fields,
                    }
                    #[derive(serde::Deserialize)]
                    struct Fields {
                        sequence: Option<usize>,
                    }
                    if let Some(sequence) = serde_json::from_str::<Record>(line)
                        .unwrap()
                        .fields
                        .sequence
                    {
                        sequences[sequence] += 1;
                    }
                }
            }
            assert_eq!(sequences, [run; ROTATION_RECORDS]);
            assert_eq!(
                boundaries,
                (1..=25).collect(),
                "whole boundary date must survive"
            );
            let today_segments = fs::read_dir(directory.path())
                .unwrap()
                .filter(|entry| {
                    entry
                        .as_ref()
                        .unwrap()
                        .file_name()
                        .to_string_lossy()
                        .starts_with(&format!("{prefix}{today}"))
                })
                .count();
            assert!(today_segments >= 2, "records must exercise size rotation");
        }
    }
}

// Linux 对 /dev/null 的写入成功而 fsync 返回 EINVAL，可单独触发交接后的同步失败
#[cfg(target_os = "linux")]
#[test]
fn failed_background_sync_keeps_original_and_writes_the_next_segment() {
    if env::var_os(CHILD_PROCESS_ENV).is_some() {
        let directory = PathBuf::from(env::var_os(LOG_DIRECTORY_ENV).unwrap());
        let mut config = logging_config(directory.clone(), false);
        config.logging.oauth_recovery = false;
        config.logging.file.async_compression = true;
        config.logging.file.async_rotation = true;
        let date = chrono::Utc::now().date_naive();
        let first = directory.join(format!("{APPLICATION_LOG_FILE_PREFIX}{date}.log"));
        std::os::unix::fs::symlink("/dev/null", &first).unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let bundle = runtime.block_on(gateway_host::initialize(config)).unwrap();
        let health = bundle.logging_health_probe();
        let payload = "x".repeat(1024 * 1024);
        tracing::info!(target: APPLICATION_LOG_TARGET, payload);
        tracing::info!(target: APPLICATION_LOG_TARGET, payload, "after rotation");
        tracing::info!(target: APPLICATION_LOG_TARGET, "still writing");
        let system = bundle.system_operations();
        drop(bundle);
        assert_eq!(system.file_log_metrics()[0].sync_failures, 1);
        assert!(matches!(
            runtime.block_on(health.check()),
            gateway_core::health::HealthState::Unhealthy(_)
        ));
        assert!(first.is_symlink());
        assert!(!first.with_extension("log.gz").exists());
        let body = read_log_file_set(&directory, APPLICATION_LOG_FILE_PREFIX);
        assert!(body.contains("after rotation") && body.contains("still writing"));
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let output = Command::new(env::current_exe().unwrap())
        .args([
            "--exact",
            "logging::writer::failed_background_sync_keeps_original_and_writes_the_next_segment",
            "--nocapture",
        ])
        .env(CHILD_PROCESS_ENV, "1")
        .env(LOG_DIRECTORY_ENV, directory.path())
        .env("RUST_LOG", "info")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn seed_log(path: &Path, date: chrono::NaiveDate, body: &str) {
    fs::write(path, body).unwrap();
    let modified = chrono::DateTime::<chrono::Utc>::from_naive_utc_and_offset(
        date.and_hms_opt(0, 0, 0).unwrap(),
        chrono::Utc,
    );
    fs::File::open(path)
        .unwrap()
        .set_modified(SystemTime::from(modified))
        .unwrap();
}
