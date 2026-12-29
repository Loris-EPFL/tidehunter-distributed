//! The coordinator process: opens the database of the configuration named by
//! [`COORDINATOR_ENV`] and runs one command per input line.
//!
//! `put FROM TO`, `check FROM TO`, `flush`, `load SECONDS THREADS FILE`,
//! `missing FILE` and `exit`. Every command answers with one line,
//! `@reply ok <value>` or `@reply error <cause>`.

use std::io::{BufRead, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tidehunter::distributed::db::Db;
use tidehunter::distributed::remote_db::RemoteDatabaseConfig;
use tidehunter::key_shape::{KeyShape, KeySpace, KeyType};

pub const COORDINATOR_ENV: &str = "TIDEHUNTER_KERNEL_TEST_COORDINATOR";
pub const COORDINATOR_TEST: &str = "coordinator_process";
pub const REPLY: &str = "@reply ";
const VALUE_BYTES: usize = 4096;

fn reply(answer: Result<String, String>) {
    let line = match answer {
        Ok(value) => format!("{REPLY}ok {value}"),
        Err(cause) => format!("{REPLY}error {}", cause.replace('\n', " ")),
    };
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{line}")
        .and_then(|()| stdout.flush())
        .expect("answer the test");
}

fn open(config_path: &Path) -> Result<Arc<Db>, String> {
    let document = std::fs::read(config_path).map_err(|error| error.to_string())?;
    let config: RemoteDatabaseConfig =
        serde_yaml::from_slice(&document).map_err(|error| error.to_string())?;
    let shape = KeyShape::new_single(8, 16, KeyType::uniform(1));
    let root = config_path.with_extension("db");
    Db::open_remote(&root, shape, config).map_err(|error| format!("{error:?}"))
}

/// Keys spread over the whole key space.
fn key(index: u64) -> [u8; 8] {
    index.wrapping_mul(0x9e37_79b9_7f4a_7c15).to_be_bytes()
}

fn value(index: u64) -> Vec<u8> {
    index.to_be_bytes().repeat(VALUE_BYTES / 8)
}

/// `load SECONDS THREADS FILE`: threads write new keys until the time is over
/// and note in `FILE` every index whose write was confirmed. Failed writes are
/// not noted.
fn load(db: &Arc<Db>, ks: KeySpace, words: &[&str]) -> Result<String, String> {
    let seconds = words[1].parse().expect("seconds");
    let threads: usize = words[2].parse().expect("a thread count");
    let noted = std::fs::File::create(words[3]).map_err(|error| error.to_string())?;
    let noted = Mutex::new(noted);
    let next = AtomicU64::new(0);
    let until = Instant::now() + Duration::from_secs(seconds);
    std::thread::scope(|scope| {
        for _ in 0..threads {
            scope.spawn(|| {
                while Instant::now() < until {
                    let index = next.fetch_add(1, Ordering::Relaxed);
                    if db.insert(ks, key(index).to_vec(), value(index)).is_ok() {
                        let mut noted = noted.lock().expect("no writer panicked");
                        writeln!(noted, "{index}").expect("note a confirmed write");
                    }
                    std::thread::sleep(Duration::from_millis(1));
                }
            });
        }
    });
    Ok(String::new())
}

/// `missing FILE`: how many indexes noted in `FILE` read nothing.
fn missing(db: &Arc<Db>, ks: KeySpace, path: &str) -> Result<String, String> {
    let noted = std::fs::read_to_string(path).map_err(|error| error.to_string())?;
    let mut missing = 0;
    for line in noted.lines() {
        let index: u64 = line.parse().expect("a key index");
        match db
            .get(ks, &key(index))
            .map_err(|error| format!("get {index}: {error:?}"))?
        {
            None => missing += 1,
            Some(found) if found.as_ref() == value(index).as_slice() => {}
            Some(_) => return Err(format!("key {index}: a wrong value")),
        }
    }
    Ok(missing.to_string())
}

fn run(db: &Arc<Db>, ks: KeySpace, words: &[&str]) -> Result<String, String> {
    let range = || -> std::ops::Range<u64> {
        let number = |word: &str| word.parse().expect("a key index");
        number(words[1])..number(words[2])
    };
    match words[0] {
        "put" => {
            for index in range() {
                db.insert(ks, key(index).to_vec(), value(index))
                    .map_err(|error| format!("put {index}: {error:?}"))?;
            }
        }
        "check" => {
            for index in range() {
                let found = db
                    .get(ks, &key(index))
                    .map_err(|error| format!("get {index}: {error:?}"))?;
                if found.as_deref() != Some(value(index).as_slice()) {
                    return Err(format!(
                        "key {index}: {} bytes instead of its value",
                        found.map_or(0, |found| found.len())
                    ));
                }
            }
        }
        "flush" => db.flush().map_err(|error| format!("{error:?}"))?,
        "load" => return load(db, ks, words),
        "missing" => return missing(db, ks, words[1]),
        other => return Err(format!("unknown command {other}")),
    }
    Ok(String::new())
}

/// Returns at once unless the test started this process as a coordinator.
pub fn serve_commands() {
    let Some(config) = std::env::var_os(COORDINATOR_ENV) else {
        return;
    };
    let db = match open(Path::new(&config)) {
        Ok(db) => db,
        Err(cause) => return reply(Err(cause)),
    };
    reply(Ok(String::new()));
    let ks = db.ks("root");
    for line in std::io::stdin().lock().lines() {
        let line = line.expect("read a command");
        let words: Vec<&str> = line.split_whitespace().collect();
        if words.first() == Some(&"exit") {
            drop(db);
            return reply(Ok(String::new()));
        }
        reply(run(&db, ks, &words));
    }
}
