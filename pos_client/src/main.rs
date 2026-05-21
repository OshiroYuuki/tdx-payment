use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

pub mod payment {
    tonic::include_proto!("payment");
}

use payment::tdx_payment_network_client::TdxPaymentNetworkClient;
use payment::{AdminRequest, TransactionRequest};

const TOTAL_TXS: u64 = 10_000;
const CONCURRENCY: usize = 500;
const DEFAULT_SERVER_URL: &str = "http://127.0.0.1:50051";
const ADMIN_KEY: &str = "admin123";
const NONCE_NAMESPACE_STRIDE: u64 = 1_000_000;
const OUTBOX_DIR: &str = "./offline_outbox";

const USER_TOKENS: [&str; 10] = [
    "user_00", "user_01", "user_02", "user_03", "user_04",
    "user_05", "user_06", "user_07", "user_08", "user_09",
];

const MERCHANT_IDS: [&str; 3] = ["merchant_00", "merchant_01", "merchant_02"];

#[derive(Clone, Debug, Serialize, Deserialize)]
struct OfflineTx {
    merchant_id: String,
    user_token: String,
    amount: f64,
    nonce: u64,
    user_signature: String,
    pos_signature: String,
}

#[derive(Debug, Serialize, Deserialize)]
struct OfflineBatch {
    client_id: u64,
    generated_at_ms: u128,
    transactions: Vec<OfflineTx>,
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

fn xorshift_next(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let server_url: &'static str = Box::leak(
        std::env::var("SERVER_URL")
            .unwrap_or_else(|_| DEFAULT_SERVER_URL.to_string())
            .into_boxed_str(),
    );
    let client_id: u64 = std::env::var("CLIENT_ID")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let trigger_export: bool = std::env::var("TRIGGER_EXPORT")
        .ok()
        .map(|s| matches!(s.to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        .unwrap_or(client_id == 0);

    let nonce_base = client_id
        .checked_mul(NONCE_NAMESPACE_STRIDE)
        .expect("CLIENT_ID * stride overflowed u64");

    println!(
        "[POS] client_id={} nonce_range={}..{}",
        client_id,
        nonce_base,
        nonce_base + TOTAL_TXS
    );

    let mut batch: Vec<OfflineTx> = Vec::with_capacity(TOTAL_TXS as usize);
    for i in 0..TOTAL_TXS {
        let nonce = nonce_base + i;
        let mut rng_state: u64 = nonce.wrapping_mul(2862933555777941757).wrapping_add(3037000493);
        if rng_state == 0 {
            rng_state = 0xDEADBEEFCAFEBABE;
        }
        let user_idx = (xorshift_next(&mut rng_state) as usize) % USER_TOKENS.len();
        let merchant_idx = (xorshift_next(&mut rng_state) as usize) % MERCHANT_IDS.len();
        let amount_cents = (xorshift_next(&mut rng_state) % 5000) + 100;
        let amount = amount_cents as f64 / 100.0;

        batch.push(OfflineTx {
            merchant_id: MERCHANT_IDS[merchant_idx].to_string(),
            user_token: USER_TOKENS[user_idx].to_string(),
            amount,
            nonce,
            user_signature: format!("USER_SIG_{}", nonce),
            pos_signature: format!("POS_SIG_{}", nonce),
        });
    }
    let batch = Arc::new(batch);

    println!("[POS] Connecting to TDX server at {}", server_url);
    let probe_ok = TdxPaymentNetworkClient::connect(server_url).await.is_ok();
    if probe_ok {
        println!("[POS] Connection OK. Starting load test.");
    } else {
        println!("[POS] Connection FAILED. Will still write the outbox file as a backup.");
    }

    let approved = Arc::new(AtomicU64::new(0));
    let denied = Arc::new(AtomicU64::new(0));
    let errored = Arc::new(AtomicU64::new(0));

    let start = Instant::now();

    if probe_ok {
        println!(
            "[POS] Firing {} transactions across {} concurrent workers...",
            TOTAL_TXS, CONCURRENCY
        );

        let semaphore = Arc::new(Semaphore::new(CONCURRENCY));
        let mut handles = Vec::with_capacity(TOTAL_TXS as usize);

        for idx in 0..TOTAL_TXS as usize {
            let permit = semaphore.clone().acquire_owned().await.unwrap();
            let approved = approved.clone();
            let denied = denied.clone();
            let errored = errored.clone();
            let batch = batch.clone();

            let handle = tokio::spawn(async move {
                let _permit = permit;
                let tx = &batch[idx];
                let req = TransactionRequest {
                    merchant_id: tx.merchant_id.clone(),
                    user_token: tx.user_token.clone(),
                    amount: tx.amount,
                    nonce: tx.nonce,
                    user_signature: tx.user_signature.clone(),
                    pos_signature: tx.pos_signature.clone(),
                };

                match TdxPaymentNetworkClient::connect(server_url).await {
                    Ok(mut client) => match client.process_transaction(req).await {
                        Ok(resp) => {
                            let resp = resp.into_inner();
                            if resp.status == "APPROVED" {
                                approved.fetch_add(1, Ordering::Relaxed);
                            } else {
                                denied.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        Err(_) => {
                            errored.fetch_add(1, Ordering::Relaxed);
                        }
                    },
                    Err(_) => {
                        errored.fetch_add(1, Ordering::Relaxed);
                    }
                }
            });
            handles.push(handle);
        }

        for h in handles {
            let _ = h.await;
        }
    } else {
        errored.store(TOTAL_TXS, Ordering::Relaxed);
    }

    let elapsed = start.elapsed();
    let approved_total = approved.load(Ordering::Relaxed);
    let denied_total = denied.load(Ordering::Relaxed);
    let errored_total = errored.load(Ordering::Relaxed);
    let total = approved_total + denied_total + errored_total;
    let tps = if elapsed.as_secs_f64() > 0.0 {
        total as f64 / elapsed.as_secs_f64()
    } else {
        0.0
    };

    println!();
    println!("================ LOAD TEST RESULTS ================");
    println!("Total Successful Transactions: {}", approved_total);
    println!("Total Denied Transactions:     {}", denied_total);
    println!("Total Errored Transactions:    {}", errored_total);
    println!("Total Transactions Attempted:  {}", total);
    println!("Elapsed:                       {:.3}s", elapsed.as_secs_f64());
    println!("Transactions Per Second (TPS): {:.2}", tps);
    println!("===================================================");

    let outbox_batch = OfflineBatch {
        client_id,
        generated_at_ms: now_ms(),
        transactions: (*batch).clone(),
    };
    std::fs::create_dir_all(OUTBOX_DIR)?;
    let outbox_filename = format!(
        "tx_batch_client{:03}_{}.json",
        client_id,
        outbox_batch.generated_at_ms
    );
    let outbox_path = Path::new(OUTBOX_DIR).join(&outbox_filename);
    let outbox_json = serde_json::to_string_pretty(&outbox_batch)?;
    std::fs::write(&outbox_path, outbox_json)?;
    let outbox_abs = std::fs::canonicalize(&outbox_path).unwrap_or_else(|_| outbox_path.clone());

    println!();
    println!("[POS] Offline backup outbox written:");
    println!("       {}", outbox_abs.display());
    println!(
        "[POS] If gRPC didn't reach the server, scp this file into the TDX VM's ./offline_inbox/ folder."
    );

    if trigger_export && probe_ok {
        println!();
        println!(
            "[POS] Triggering daily export on TDX server (client_id={})...",
            client_id
        );
        match TdxPaymentNetworkClient::connect(server_url).await {
            Ok(mut admin_client) => {
                match admin_client
                    .trigger_daily_export(AdminRequest {
                        admin_key: ADMIN_KEY.to_string(),
                    })
                    .await
                {
                    Ok(resp) => {
                        println!("[POS] Export response: {}", resp.into_inner().message);
                    }
                    Err(e) => eprintln!("[POS] Export RPC failed: {}", e),
                }
            }
            Err(e) => eprintln!("[POS] Could not reach server for export: {}", e),
        }
    } else if !trigger_export {
        println!();
        println!("[POS] Skipping export trigger (TRIGGER_EXPORT not set; another client is leader).");
    } else {
        println!();
        println!(
            "[POS] Skipping export trigger (gRPC connection was down). Trigger it manually later."
        );
    }

    Ok(())
}
