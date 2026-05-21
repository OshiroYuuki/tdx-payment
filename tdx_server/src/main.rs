use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use tonic::{transport::Server, Request, Response, Status};

pub mod payment {
    tonic::include_proto!("payment");
}

use payment::tdx_payment_network_server::{TdxPaymentNetwork, TdxPaymentNetworkServer};
use payment::{AdminRequest, AdminResponse, TransactionRequest, TransactionResponse};

const ADMIN_KEY: &str = "admin123";
const LISTEN_ADDR: &str = "0.0.0.0:50051";
const EXPORT_DIR: &str = "./zkvm_exports";
const OFFLINE_INBOX_DIR: &str = "./offline_inbox";
const OFFLINE_PROCESSED_SUBDIR: &str = "processed";
const OFFLINE_POLL_SECS: u64 = 5;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct TxLog {
    nonce: u64,
    merchant_id: String,
    user_token: String,
    amount: f64,
    user_signature: String,
    pos_signature: String,
    timestamp_ms: u128,
    source: String,
}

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

#[derive(Debug)]
struct State {
    balances: HashMap<String, f64>,
    transactions: Vec<TxLog>,
    seen_nonces: HashSet<u64>,
}

impl State {
    fn new() -> Self {
        let mut balances = HashMap::new();
        for i in 0..10 {
            balances.insert(format!("user_{:02}", i), 1_000_000.0);
        }
        for i in 0..3 {
            balances.insert(format!("merchant_{:02}", i), 0.0);
        }
        Self {
            balances,
            transactions: Vec::new(),
            seen_nonces: HashSet::new(),
        }
    }
}

enum ApplyResult {
    Approved,
    Denied,
    Duplicate,
}

fn apply_transaction(state: &mut State, tx: &OfflineTx, source: &str) -> ApplyResult {
    if !state.seen_nonces.insert(tx.nonce) {
        return ApplyResult::Duplicate;
    }
    let user_balance = state.balances.get(&tx.user_token).copied().unwrap_or(-1.0);
    let approved = user_balance >= 0.0 && tx.amount > 0.0 && user_balance >= tx.amount;
    if approved {
        *state.balances.entry(tx.user_token.clone()).or_insert(0.0) -= tx.amount;
        *state.balances.entry(tx.merchant_id.clone()).or_insert(0.0) += tx.amount;
        state.transactions.push(TxLog {
            nonce: tx.nonce,
            merchant_id: tx.merchant_id.clone(),
            user_token: tx.user_token.clone(),
            amount: tx.amount,
            user_signature: tx.user_signature.clone(),
            pos_signature: tx.pos_signature.clone(),
            timestamp_ms: now_ms(),
            source: source.to_string(),
        });
        ApplyResult::Approved
    } else {
        ApplyResult::Denied
    }
}

#[derive(Serialize, Deserialize)]
struct DailyLedgerExport {
    initial_state_root: String,
    final_state_root: String,
    tx_count: usize,
    transactions: Vec<TxLog>,
    final_balances: HashMap<String, f64>,
    export_timestamp_ms: u128,
    attestation_mode: String,
    tdx_quote_len: usize,
    tdx_quote_hex: String,
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

fn hash_state(balances: &HashMap<String, f64>) -> String {
    let mut keys: Vec<&String> = balances.keys().collect();
    keys.sort();
    let mut hasher = Sha256::new();
    for k in keys {
        hasher.update(k.as_bytes());
        hasher.update(balances[k].to_le_bytes());
    }
    format!("0x{}", hex::encode(hasher.finalize()))
}

#[cfg(feature = "tdx-attest")]
fn generate_tdx_quote(report_data_input: &[u8]) -> Result<(Vec<u8>, &'static str), String> {
    use std::fs::OpenOptions;
    use std::os::unix::io::AsRawFd;

    const TDX_REPORT_DATA_LEN: usize = 64;
    const TDX_REPORT_LEN: usize = 1024;
    // ioctl: _IOWR('T', 1, struct{[u8;64],[u8;1024]}) — kernel linux/tdx-guest.h
    const TDX_CMD_GET_REPORT0: libc::c_ulong = 0xC440_5401;

    #[repr(C)]
    struct TdxReportReq {
        report_data: [u8; TDX_REPORT_DATA_LEN],
        td_report: [u8; TDX_REPORT_LEN],
    }

    let mut req = TdxReportReq {
        report_data: [0u8; TDX_REPORT_DATA_LEN],
        td_report: [0u8; TDX_REPORT_LEN],
    };

    let hash = Sha256::digest(report_data_input);
    req.report_data[..32].copy_from_slice(&hash);

    let fd = OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/tdx_guest")
        .map_err(|e| format!("open /dev/tdx_guest failed: {}. Is this a TDX guest?", e))?;

    let ret = unsafe {
        libc::ioctl(
            fd.as_raw_fd(),
            TDX_CMD_GET_REPORT0,
            &mut req as *mut TdxReportReq,
        )
    };

    if ret != 0 {
        let errno = unsafe { *libc::__errno_location() };
        return Err(format!(
            "ioctl TDX_CMD_GET_REPORT0 failed: errno={} ({})",
            errno,
            std::io::Error::from_raw_os_error(errno),
        ));
    }

    Ok((req.td_report.to_vec(), "real_tdx_hw_report"))
}

#[cfg(not(feature = "tdx-attest"))]
fn generate_tdx_quote(report_data_input: &[u8]) -> Result<(Vec<u8>, &'static str), String> {
    let h = Sha256::digest(report_data_input);
    let mock = format!("MOCK_TDX_QUOTE_NO_HW_SHA256_{}", hex::encode(h));
    Ok((mock.into_bytes(), "mock"))
}

pub struct TdxService {
    state: Arc<Mutex<State>>,
    initial_state_root: String,
}

impl TdxService {
    fn new() -> Self {
        let state = State::new();
        let initial_state_root = hash_state(&state.balances);
        println!("[TDX] Initial state root: {}", initial_state_root);
        Self {
            state: Arc::new(Mutex::new(state)),
            initial_state_root,
        }
    }
}

#[tonic::async_trait]
impl TdxPaymentNetwork for TdxService {
    async fn process_transaction(
        &self,
        request: Request<TransactionRequest>,
    ) -> Result<Response<TransactionResponse>, Status> {
        let req = request.into_inner();
        let nonce = req.nonce;

        let off = OfflineTx {
            merchant_id: req.merchant_id,
            user_token: req.user_token,
            amount: req.amount,
            nonce,
            user_signature: req.user_signature,
            pos_signature: req.pos_signature,
        };

        let mut state = self.state.lock().await;
        let result = apply_transaction(&mut state, &off, "grpc");
        drop(state);

        let status = match result {
            ApplyResult::Approved => "APPROVED",
            ApplyResult::Denied => "DENIED",
            ApplyResult::Duplicate => "DENIED",
        };

        Ok(Response::new(TransactionResponse {
            nonce,
            status: status.to_string(),
            tdx_quote: "MOCK_TDX_SIG_SHA256".to_string(),
        }))
    }

    async fn trigger_daily_export(
        &self,
        request: Request<AdminRequest>,
    ) -> Result<Response<AdminResponse>, Status> {
        let req = request.into_inner();
        if req.admin_key != ADMIN_KEY {
            return Err(Status::permission_denied("invalid admin key"));
        }

        let state = self.state.lock().await;
        let final_state_root = hash_state(&state.balances);
        let tx_count = state.transactions.len();

        let attestation_input = format!(
            "{}|{}|{}|{}",
            self.initial_state_root, final_state_root, tx_count, now_ms()
        );
        let (quote_bytes, attestation_mode) = generate_tdx_quote(attestation_input.as_bytes())
            .map_err(|e| Status::internal(format!("attestation failed: {}", e)))?;

        let export = DailyLedgerExport {
            initial_state_root: self.initial_state_root.clone(),
            final_state_root: final_state_root.clone(),
            tx_count,
            transactions: state.transactions.clone(),
            final_balances: state.balances.clone(),
            export_timestamp_ms: now_ms(),
            attestation_mode: attestation_mode.to_string(),
            tdx_quote_len: quote_bytes.len(),
            tdx_quote_hex: hex::encode(&quote_bytes),
        };

        drop(state);

        let json = serde_json::to_string_pretty(&export)
            .map_err(|e| Status::internal(format!("serde error: {}", e)))?;

        std::fs::create_dir_all(EXPORT_DIR)
            .map_err(|e| Status::internal(format!("mkdir error: {}", e)))?;
        let filename = format!("daily_ledger_export_{}.json", now_ms());
        let path = Path::new(EXPORT_DIR).join(&filename);
        std::fs::write(&path, &json)
            .map_err(|e| Status::internal(format!("write error: {}", e)))?;

        let abs = std::fs::canonicalize(&path).unwrap_or_else(|_| path.clone());

        let msg = format!(
            "EXPORTED {} txs. initial_root={} final_root={} attestation_mode={} quote_len={} path={}",
            tx_count,
            self.initial_state_root,
            final_state_root,
            attestation_mode,
            export.tdx_quote_len,
            abs.display(),
        );
        println!("[TDX] {}", msg);

        Ok(Response::new(AdminResponse { message: msg }))
    }
}

async fn offline_inbox_poller(state: Arc<Mutex<State>>) {
    let inbox = PathBuf::from(OFFLINE_INBOX_DIR);
    let processed = inbox.join(OFFLINE_PROCESSED_SUBDIR);
    let _ = std::fs::create_dir_all(&processed);
    println!(
        "[TDX] Polling offline inbox every {}s: {}",
        OFFLINE_POLL_SECS,
        inbox.display()
    );

    loop {
        tokio::time::sleep(Duration::from_secs(OFFLINE_POLL_SECS)).await;

        let entries = match std::fs::read_dir(&inbox) {
            Ok(e) => e,
            Err(_) => continue,
        };

        for entry in entries.flatten() {
            let path = entry.path();
            if !path.is_file() {
                continue;
            }
            if path.extension().and_then(|s| s.to_str()) != Some("json") {
                continue;
            }
            let raw = match std::fs::read_to_string(&path) {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("[TDX] offline: read fail {}: {}", path.display(), e);
                    continue;
                }
            };
            let batch: OfflineBatch = match serde_json::from_str(&raw) {
                Ok(b) => b,
                Err(e) => {
                    eprintln!("[TDX] offline: parse fail {}: {}", path.display(), e);
                    continue;
                }
            };

            let mut approved = 0u64;
            let mut denied = 0u64;
            let mut duplicate = 0u64;
            {
                let mut s = state.lock().await;
                for tx in &batch.transactions {
                    match apply_transaction(&mut s, tx, "offline_inbox") {
                        ApplyResult::Approved => approved += 1,
                        ApplyResult::Denied => denied += 1,
                        ApplyResult::Duplicate => duplicate += 1,
                    }
                }
            }

            let fname = path.file_name().unwrap().to_os_string();
            let dest = processed.join(&fname);
            if let Err(e) = std::fs::rename(&path, &dest) {
                eprintln!("[TDX] offline: move fail {}: {}", path.display(), e);
            }

            println!(
                "[TDX] offline: ingested {} (client_id={}, approved={}, denied={}, duplicate={})",
                fname.to_string_lossy(),
                batch.client_id,
                approved,
                denied,
                duplicate,
            );
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr = LISTEN_ADDR.parse()?;
    let service = TdxService::new();
    let state_for_poller = service.state.clone();

    std::fs::create_dir_all(EXPORT_DIR)?;
    std::fs::create_dir_all(OFFLINE_INBOX_DIR)?;

    let export_abs = std::fs::canonicalize(EXPORT_DIR)?;
    let inbox_abs = std::fs::canonicalize(OFFLINE_INBOX_DIR)?;

    println!("[TDX] TDX Payment Network listening on {}", addr);
    println!("[TDX] zkVM export directory:   {}", export_abs.display());
    println!("[TDX] Offline inbox directory: {}", inbox_abs.display());
    println!("[TDX] Initialized 10 users (user_00..user_09) with 1,000,000 credit each");
    println!("[TDX] Initialized 3 merchants (merchant_00..merchant_02) with 0 balance");
    #[cfg(feature = "tdx-attest")]
    println!("[TDX] Attestation: REAL Intel TDX hardware quote (feature `tdx-attest` enabled)");
    #[cfg(not(feature = "tdx-attest"))]
    println!("[TDX] Attestation: MOCK quote (rebuild with `--features tdx-attest` on TDX hardware)");

    tokio::spawn(offline_inbox_poller(state_for_poller));

    Server::builder()
        .add_service(TdxPaymentNetworkServer::new(service))
        .serve(addr)
        .await?;

    Ok(())
}
