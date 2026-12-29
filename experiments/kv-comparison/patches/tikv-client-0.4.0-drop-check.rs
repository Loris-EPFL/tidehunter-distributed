//! Put batches against a real cluster while its regions change, then read back
//! every key of every call that reported success.
//!
//! Usage: drop_check <pd host:port> <seconds>

use std::time::{Duration, Instant};

use tikv_client::{RawClient, Result};

const CALLERS: u64 = 16;
const BATCH: u64 = 64;

/// 32 bytes spread over the whole key space, so one batch spans many regions.
fn key(id: u64) -> Vec<u8> {
    let mut state = id;
    let mut key = Vec::with_capacity(32);
    for _ in 0..4 {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = state;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        key.extend_from_slice(&(mixed ^ (mixed >> 31)).to_be_bytes());
    }
    key
}

#[tokio::main]
async fn main() -> Result<()> {
    let arguments: Vec<String> = std::env::args().collect();
    let address = arguments[1].clone();
    let client = RawClient::new(vec![address.clone()]).await?;
    let end = Instant::now() + Duration::from_secs(arguments[2].parse().unwrap_or(60));
    let callers: Vec<_> = (0..CALLERS)
        .map(|caller| {
            let address = address.clone();
            tokio::spawn(async move {
                let (mut acknowledged, mut refused) = (Vec::new(), 0_u64);
                let mut next = caller << 40;
                while Instant::now() < end {
                    // A new client has no region cached: every batch looks its
                    // regions up, as one does after they changed.
                    let client = match RawClient::new(vec![address.clone()]).await {
                        Ok(client) => client,
                        Err(_) => continue,
                    };
                    let ids: Vec<u64> = (next..next + BATCH).collect();
                    next += BATCH;
                    let pairs: Vec<(Vec<u8>, Vec<u8>)> =
                        ids.iter().map(|&id| (key(id), vec![7; 1024])).collect();
                    match client.batch_put(pairs).await {
                        Ok(()) => acknowledged.extend(ids),
                        Err(_) => refused += 1,
                    }
                }
                (acknowledged, refused)
            })
        })
        .collect();
    let (mut acknowledged, mut refused) = (Vec::new(), 0);
    for caller in callers {
        let (ids, errors) = caller.await.expect("a caller panicked");
        acknowledged.extend(ids);
        refused += errors;
    }
    println!(
        "written: {} keys in calls that reported success, {refused} calls reported an error",
        acknowledged.len()
    );
    // Let the region changes end before reading.
    tokio::time::sleep(Duration::from_secs(30)).await;
    let (mut missing, mut unread) = (0_u64, 0_u64);
    for chunk in acknowledged.chunks(256) {
        let reads: Vec<_> = chunk
            .iter()
            .map(|&id| {
                let client = client.clone();
                tokio::spawn(async move { (id, client.get(key(id)).await) })
            })
            .collect();
        for read in reads {
            match read.await.expect("a reader panicked") {
                (_, Ok(Some(_))) => {}
                (id, Ok(None)) => {
                    missing += 1;
                    if missing <= 5 {
                        println!("missing id={id}");
                    }
                }
                (_, Err(_)) => unread += 1,
            }
        }
    }
    println!("read back: {missing} acknowledged keys are missing, {unread} reads failed");
    Ok(())
}
