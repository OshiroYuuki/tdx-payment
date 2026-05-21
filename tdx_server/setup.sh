#!/usr/bin/env bash
set -e

echo "=== TDX Server Setup ==="

# ── Rust ─────────────────────────────────────────────────────────────────────
if ! command -v cargo &>/dev/null; then
    echo "[1/4] Installing Rust..."
    curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --no-modify-path
    source "$HOME/.cargo/env"
    echo "      Rust installed: $(rustc --version)"
else
    source "$HOME/.cargo/env" 2>/dev/null || true
    echo "[1/4] Rust already installed: $(rustc --version)"
fi

# ── protoc ───────────────────────────────────────────────────────────────────
if ! command -v protoc &>/dev/null; then
    echo "[2/4] Installing protobuf compiler..."
    sudo apt-get update -qq && sudo apt-get install -y -qq protobuf-compiler
    echo "      protoc installed: $(protoc --version)"
else
    echo "[2/4] protoc already installed: $(protoc --version)"
fi

# ── Build ─────────────────────────────────────────────────────────────────────
echo "[3/4] Building tdx_server (release)..."
cd "$(dirname "$0")"
cargo build --release
echo "      Binary: $(pwd)/target/release/tdx_server"

# ── Directories ──────────────────────────────────────────────────────────────
echo "[4/4] Creating output directories..."
mkdir -p zkvm_exports offline_inbox/processed
echo "      zkvm_exports/   — export files for the SP1 zkVM go here"
echo "      offline_inbox/  — drop client batch JSON files here if gRPC is down"

echo ""
echo "=== Setup complete ==="
echo ""
echo "To start the server (mock attestation):"
echo "  ./target/release/tdx_server"
echo ""
echo "To start with real Intel TDX attestation (run this inside the TDX VM only):"
echo "  cargo build --release --features tdx-attest"
echo "  ./target/release/tdx_server"
