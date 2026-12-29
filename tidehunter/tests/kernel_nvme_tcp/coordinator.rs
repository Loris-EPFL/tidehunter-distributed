//! The coordinator process: opens the database of the configuration named by
//! [`COORDINATOR_ENV`] and runs one command per input line.
//!
//! `put FROM TO`, `check FROM TO`, `flush`, `stats` and `exit`. Every command
//! answers with one line, `@reply ok <value>` or `@reply error <cause>`.

use std::io::{BufRead, Write};
use std::path::Path;
use std::sync::Arc;
use tidehunter::distributed::remote_db::RemoteDatabaseConfig;
use tidehunter::distributed::sui::Db;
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
        "stats" => {
            let stats = db.live_nvmeof_stats().ok_or("no live statistics")?;
            return serde_json::to_string(&stats).map_err(|error| error.to_string());
        }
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
