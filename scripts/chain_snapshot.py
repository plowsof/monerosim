#!/usr/bin/env python3
"""chain_snapshot.py - generate, cache and verify chain snapshots.

See docs/CHAIN_SNAPSHOT.md and
docs/superpowers/specs/2026-09-23-difficulty-preload-design.md Sec 5 "A: chain
snapshot" for the design this implements.

Four subcommands:

  export         Drive an offline monerod-sim over a generator run's data dir
                 and dump every block from height 1..tip into a git-trackable
                 preset (blocks.jsonl.gz + manifest.json).

  build-template Materialize a preset into a real LMDB data dir once per
                 machine, cached under ~/.monerosim/chain_snapshots/<key>/, by
                 replaying its blocks through a fresh offline monerod-sim's
                 submit_block RPC (real PoW re-verification).

  fund           Mine a short chain straight to one wallet per agent, so that a
                 generateblocks run can send transactions from the start.

  verify         Check a preset's manifest against schema + monero.pin +
                 the "tip lands just before the Shadow epoch" timestamp rule.

Deviation from the design doc: blocks are gzip-compressed (blocks.jsonl.gz),
not zstd, to avoid adding a new Python dependency.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import os
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional

import requests

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from scripts.scenario_parser import parse_range_pattern  # noqa: E402

DEFAULT_CACHE_ROOT = Path.home() / ".monerosim" / "chain_snapshots"
DEFAULT_BINARY = Path.home() / ".monerosim" / "bin" / "monerod-sim"
STOCK_BINARY = Path.home() / ".monerosim" / "bin" / "monerod"
WALLET_BINARY = Path.home() / ".monerosim" / "bin" / "monero-wallet-rpc"
# `fund` mines from this moment (UTC), so the tip lands before the epoch.
FUND_CLOCK = "1999-12-31 23:30:00"
FUND_BATCH = 10  # blocks per turn
# Blocks mined after the last payout: coinbases unlock after 60.
FUND_UNLOCK_BLOCKS = 100
NETWORK_ID = "regtest-fakechain"
# Shadow's simulated clock starts at 2000-01-01 00:00 UTC.
SHADOW_EPOCH = 946684800
MAX_TIP_GAP_SECONDS = 1800  # 30 minutes; see design doc Sec 5 "Gap check".
RPC_READY_TIMEOUT_S = 60
RPC_TIMEOUT_S = 30
DAEMON_STOP_TIMEOUT_S = 30


def normalize_hashrate(hashrate: float) -> Any:
    """Write ints for integral hashrates (10.0 -> 10) so existing-style
    manifests stay byte-identical; fractional hashrates (10.5) pass through
    as floats."""
    if float(hashrate).is_integer():
        return int(hashrate)
    return hashrate


class ChainSnapshotError(Exception):
    """Raised for any export/build-template/verify failure."""


# --------------------------------------------------------------------------
# small RPC + process helpers
# --------------------------------------------------------------------------

def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _rpc_call(port: int, method: str, params: Any = None, timeout: int = RPC_TIMEOUT_S) -> Any:
    payload: dict = {"jsonrpc": "2.0", "id": "0", "method": method}
    if params is not None:
        payload["params"] = params
    resp = requests.post(
        f"http://127.0.0.1:{port}/json_rpc",
        json=payload,
        timeout=timeout,
    )
    resp.raise_for_status()
    body = resp.json()
    if "error" in body:
        raise ChainSnapshotError(f"RPC {method} failed: {body['error']}")
    return body["result"]


def _wait_for_rpc(port: int, proc: subprocess.Popen, timeout: int = RPC_READY_TIMEOUT_S,
                  method: str = "get_info", name: str = "monerod-sim") -> None:
    deadline = time.monotonic() + timeout
    last_err: Optional[Exception] = None
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise ChainSnapshotError(
                f"{name} exited early (code {proc.returncode}) while waiting for RPC"
            )
        try:
            _rpc_call(port, method, timeout=5)
            return
        except (requests.RequestException, ChainSnapshotError) as e:
            last_err = e
            time.sleep(0.5)
    raise ChainSnapshotError(f"{name} RPC never became ready on port {port}: {last_err}")


def _start_daemon(
    binary: Path,
    data_dir: Path,
    rpc_port: int,
    p2p_port: int,
    log_path: Path,
    extra_args: Optional[list] = None,
    prefix: Optional[list] = None,
    env: Optional[dict] = None,
) -> subprocess.Popen:
    data_dir.mkdir(parents=True, exist_ok=True)
    args = [
        *(prefix or []),
        str(binary),
        "--regtest",
        "--keep-fakechain",
        "--offline",
        "--data-dir", str(data_dir),
        "--rpc-bind-port", str(rpc_port),
        "--p2p-bind-port", str(p2p_port),
        "--no-igd",
        "--non-interactive",
        "--log-level", "0",
        "--log-file", str(log_path),
    ]
    if extra_args:
        args.extend(extra_args)
    with open(log_path, "ab") as logf:
        proc = subprocess.Popen(args, stdout=logf, stderr=subprocess.STDOUT, env=env,
                                start_new_session=True)
    return proc


def _stop_daemon(proc: subprocess.Popen) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=DAEMON_STOP_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=10)


def _stop_by_rpc(proc: subprocess.Popen, ask: Callable[[], Any]) -> None:
    if proc.poll() is None:
        try:
            ask()
            proc.wait(timeout=DAEMON_STOP_TIMEOUT_S)
        except (requests.RequestException, ChainSnapshotError, subprocess.TimeoutExpired):
            # faketime does not pass signals on, so end its child too.
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait(timeout=10)


def _copy_sparse(src: Path, dst: Path) -> None:
    """Copy a directory tree, preserving LMDB sparse holes. dst must not exist."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["cp", "--sparse=always", "-r", str(src), str(dst)], check=True)


def _read_monero_pin() -> str:
    return (REPO_ROOT / "monero.pin").read_text().strip()


# --------------------------------------------------------------------------
# difficulty/interval stats (pure functions; no daemon needed, unit-testable)
# --------------------------------------------------------------------------

DIFFICULTY_STATS_WINDOW = 735  # one full DAA window (720) plus margin

# Monero v0.18 DAA constants (src/cryptonote_config.h) and the tolerance the
# next-block difficulty at the tip must meet against D0. The DAA's own spread
# over a full 600-block (cut) window is ~4 %; the 2026-09-26 h10 snapshot was
# 9.8 % low and every consumer ran ~10 % fast.
DAA_WINDOW, DAA_LAG, DAA_CUT, DAA_TARGET_S = 720, 15, 60, 120
D_NEXT_TOLERANCE = 0.05


def _next_difficulty(timestamps: list, cumulative: list) -> int:
    """cryptonote_basic/difficulty.cpp next_difficulty(), exactly (including
    sorting the timestamps but not the cumulative difficulties)."""
    if len(timestamps) > DAA_WINDOW:
        timestamps, cumulative = timestamps[:DAA_WINDOW], cumulative[:DAA_WINDOW]
    n = len(timestamps)
    if n <= 1:
        return 1
    timestamps = sorted(timestamps)
    if n <= DAA_WINDOW - 2 * DAA_CUT:
        b, e = 0, n
    else:
        b = (n - (DAA_WINDOW - 2 * DAA_CUT) + 1) // 2
        e = b + (DAA_WINDOW - 2 * DAA_CUT)
    span = max(timestamps[e - 1] - timestamps[b], 1)
    work = cumulative[e - 1] - cumulative[b]
    return (work * DAA_TARGET_S + span - 1) // span


def next_difficulty_at_tip(diffs: list, timestamps: list) -> int:
    """Difficulty monerod assigns to the block after the tip, given per-height
    difficulties and header timestamps of heights 1..n (index 0 == height 1).
    Mirrors Blockchain::get_difficulty_for_next_block: the last
    DIFFICULTY_BLOCKS_COUNT (735) blocks, genesis excluded."""
    n = len(timestamps)
    h = n + 1
    off = h - min(h, DAA_WINDOW + DAA_LAG)
    if off == 0:
        off = 1
    cumulative, c = [], 0
    for d in diffs[:n]:
        c += d
        cumulative.append(c)
    return _next_difficulty(timestamps[off - 1:n], cumulative[off - 1:n])


def _block_timestamp(blob_hex: str) -> int:
    """Header timestamp from a block blob (varint major, minor, timestamp)."""
    b = bytes.fromhex(blob_hex[:64])
    i = 0
    out = []
    for _ in range(3):
        v = shift = 0
        while True:
            c = b[i]; i += 1
            v |= (c & 0x7F) << shift
            shift += 7
            if c < 0x80:
                break
        out.append(v)
    return out[2]



def compute_difficulty_stats(
    diffs: list, timestamps: list, window: int = DIFFICULTY_STATS_WINDOW
) -> dict:
    """Given per-height difficulty and timestamp lists (index 0 == height 1,
    same length, ascending height order), compute:

    - d0_measured: median difficulty over the last `window` blocks (the
      settled tip difficulty actually mined, vs. the nominal target D0).
    - median_block_interval_s: median inter-block time over the last
      `window` blocks (uses one extra earlier timestamp, when available, so
      the interval count matches `window`).
    - convergence_height: the smallest height h such that every block from
      h to the tip stays within 10% of d0_measured (a backward scan from
      the tip, so late transient noise doesn't reset it) — 1 if the chain
      never leaves that band, tip height if it doesn't converge until the
      very last block.

    Returns a dict with those three keys, all None if `diffs` is empty.
    """
    height = len(diffs)
    if height == 0:
        return {"d0_measured": None, "median_block_interval_s": None, "convergence_height": None}

    w = min(window, height)
    last_diffs = diffs[-w:]
    d0_measured = statistics.median(last_diffs)

    ts_window = timestamps[-(w + 1):] if height > w else timestamps[-w:]
    intervals = [ts_window[i + 1] - ts_window[i] for i in range(len(ts_window) - 1)]
    median_interval = statistics.median(intervals) if intervals else None

    convergence_height = height
    band = 0.10 * d0_measured if d0_measured else 0
    for h in range(height, 0, -1):
        if abs(diffs[h - 1] - d0_measured) <= band:
            convergence_height = h
        else:
            break

    return {
        "d0_measured": d0_measured,
        "median_block_interval_s": median_interval,
        "convergence_height": convergence_height,
    }


# --------------------------------------------------------------------------
# export
# --------------------------------------------------------------------------

def cmd_export(args: argparse.Namespace) -> int:
    src_data_dir = Path(args.data_dir).resolve()
    if not src_data_dir.is_dir():
        raise ChainSnapshotError(f"--data-dir not found: {src_data_dir}")
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="chain_snapshot_export_") as tmp:
        tmp_path = Path(tmp)
        work_data_dir = tmp_path / "data"
        # Never mutate the input: work on a copy.
        _copy_sparse(src_data_dir, work_data_dir)

        rpc_port = _free_port()
        p2p_port = _free_port()
        log_path = tmp_path / "monerod.log"
        proc = _start_daemon(Path(args.binary), work_data_dir, rpc_port, p2p_port, log_path)
        try:
            _wait_for_rpc(rpc_port, proc)

            count = _rpc_call(rpc_port, "get_block_count")["count"]
            tip_height = count - 1
            if tip_height < 1:
                raise ChainSnapshotError(f"chain at {src_data_dir} has no mined blocks (height {tip_height})")

            genesis = _rpc_call(rpc_port, "get_block", {"height": 0})
            genesis_hash = genesis["block_header"]["hash"]

            blocks_path = out_dir / "blocks.jsonl.gz"
            tip_hash = None
            tip_timestamp = None
            diffs = []
            timestamps = []
            with gzip.open(blocks_path, "wt", encoding="utf-8") as gz:
                for height in range(1, tip_height + 1):
                    blk = _rpc_call(rpc_port, "get_block", {"height": height})
                    header = blk["block_header"]
                    gz.write(json.dumps({
                        "height": height,
                        "hash": header["hash"],
                        "blob": blk["blob"],
                    }) + "\n")
                    tip_hash = header["hash"]
                    tip_timestamp = header["timestamp"]
                    diffs.append(header["difficulty"])
                    timestamps.append(header["timestamp"])
        finally:
            _stop_daemon(proc)

    stats = compute_difficulty_stats(diffs, timestamps)
    d_next = next_difficulty_at_tip(diffs, timestamps)

    manifest = {
        "height": tip_height,
        "D0": args.d0,
        "d0_measured": stats["d0_measured"],
        "median_block_interval_s": stats["median_block_interval_s"],
        "convergence_height": stats["convergence_height"],
        "d_next_at_tip": d_next,
        "total_hashrate": normalize_hashrate(args.total_hashrate),
        "monero_pin": _read_monero_pin(),
        "hf_schedule": args.hf_schedule,
        "network_id": NETWORK_ID,
        "genesis_hash": genesis_hash,
        "tip_timestamp": tip_timestamp,
        "tip_hash": tip_hash,
        "generated_by_run": args.generated_by,
        "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    with open(out_dir / "manifest.json", "w") as f:
        json.dump(manifest, f, indent=2, sort_keys=True)
        f.write("\n")

    print(f"Exported {tip_height} blocks to {out_dir}")
    print(json.dumps(manifest, indent=2, sort_keys=True))

    if args.d0 and abs(d_next - args.d0) / args.d0 > D_NEXT_TOLERANCE:
        print(
            f"ERROR: the block after the tip gets difficulty {d_next}, "
            f"{(d_next - args.d0) / args.d0 * 100:+.1f}% vs D0 {args.d0} (tolerance "
            f"{D_NEXT_TOLERANCE * 100:.0f}%). Every consumer would start off-equilibrium; "
            f"regenerate (longer run or another seed) instead of committing. "
            f"The files were written for inspection; `verify` will reject them.",
            file=sys.stderr,
        )
        return 2

    d0_measured = stats["d0_measured"]
    if d0_measured is not None and args.d0:
        pct_off = abs(d0_measured - args.d0) / args.d0 * 100
        if pct_off > 25:
            print(
                f"WARNING: d0_measured ({d0_measured}) is {pct_off:.1f}% off nominal D0 "
                f"({args.d0}) — the effective hashrate under these settings is NOT the "
                f"nominal {args.total_hashrate} h/s. Document this in docs/CHAIN_SNAPSHOT.md "
                f"and chain_snapshots/README.md.",
                file=sys.stderr,
            )
    return 0


# --------------------------------------------------------------------------
# build-template
# --------------------------------------------------------------------------

def manifest_key(manifest: dict) -> str:
    """Deterministic cache key: sha256(D0, monero_pin, hf_schedule, network_id, height)[:16]."""
    parts = [
        str(manifest["D0"]),
        str(manifest["monero_pin"]),
        str(manifest.get("hf_schedule") or ""),
        str(manifest["network_id"]),
        str(manifest["height"]),
    ]
    digest = hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()
    return digest[:16]


def load_manifest(preset_dir: Path) -> dict:
    manifest_path = preset_dir / "manifest.json"
    if not manifest_path.is_file():
        raise ChainSnapshotError(f"no manifest.json in {preset_dir}")
    with open(manifest_path) as f:
        return json.load(f)


def load_blocks(preset_dir: Path) -> list:
    blocks_path = preset_dir / "blocks.jsonl.gz"
    if not blocks_path.is_file():
        raise ChainSnapshotError(f"no blocks.jsonl.gz in {preset_dir}")
    blocks = []
    with gzip.open(blocks_path, "rt", encoding="utf-8") as gz:
        for line in gz:
            line = line.strip()
            if not line:
                continue
            blocks.append(json.loads(line))
    blocks.sort(key=lambda b: b["height"])
    return blocks


def cmd_build_template(args: argparse.Namespace) -> int:
    preset_dir = Path(args.preset)
    manifest = load_manifest(preset_dir)
    key = manifest_key(manifest)
    cache_root = Path(args.cache_root)
    cache_dir = cache_root / key

    if cache_dir.is_dir() and (cache_dir / "manifest.json").is_file():
        print(f"Cache hit: {cache_dir}")
        return 0

    blocks = load_blocks(preset_dir)
    if len(blocks) != manifest["height"]:
        raise ChainSnapshotError(
            f"manifest height {manifest['height']} does not match {len(blocks)} blocks in blocks.jsonl.gz"
        )

    with tempfile.TemporaryDirectory(prefix="chain_snapshot_build_") as tmp:
        tmp_path = Path(tmp)
        work_data_dir = tmp_path / "data"
        rpc_port = _free_port()
        p2p_port = _free_port()
        log_path = tmp_path / "monerod.log"
        extra_args = None
        if getattr(args, "fixed_difficulty", None):
            # Dev/test convenience only (e.g. tiny fixture presets): the real
            # generation recipe never sets this, since it defeats the DAA the
            # snapshot exists to warm up. Must match whatever regime the
            # preset's blocks were actually mined under, or replay's own
            # difficulty computation (a pure function of the chain's own
            # history) will disagree with the embedded PoW targets.
            extra_args = ["--fixed-difficulty", str(args.fixed_difficulty)]
        proc = _start_daemon(Path(args.binary), work_data_dir, rpc_port, p2p_port, log_path, extra_args)
        try:
            _wait_for_rpc(rpc_port, proc)
            for block in blocks:
                _rpc_call(rpc_port, "submit_block", [block["blob"]])

            count = _rpc_call(rpc_port, "get_block_count")["count"]
            got_height = count - 1
            if got_height != manifest["height"]:
                raise ChainSnapshotError(
                    f"after replay, height {got_height} != manifest height {manifest['height']}"
                )
            last = _rpc_call(rpc_port, "get_last_block_header")["block_header"]
            if last["hash"] != manifest["tip_hash"]:
                raise ChainSnapshotError(
                    f"after replay, tip hash {last['hash']} != manifest tip_hash {manifest['tip_hash']}"
                )
        finally:
            _stop_daemon(proc)

        cache_root.mkdir(parents=True, exist_ok=True)
        if cache_dir.exists():
            shutil.rmtree(cache_dir)
        shutil.move(str(work_data_dir), str(cache_dir))

    with open(cache_dir / "manifest.json", "w") as f:
        json.dump(manifest, f, indent=2, sort_keys=True)
        f.write("\n")

    print(f"Built template cache: {cache_dir}")
    return 0


# --------------------------------------------------------------------------
# verify
# --------------------------------------------------------------------------

REQUIRED_MANIFEST_KEYS = [
    "height", "D0", "total_hashrate", "monero_pin", "hf_schedule",
    "network_id", "genesis_hash", "tip_timestamp", "tip_hash",
    "generated_by_run", "created_at",
]


def verify_manifest(manifest: dict, expected_monero_pin: Optional[str] = None) -> list:
    """Return a list of failure strings; empty list = PASS."""
    failures = []

    for key in REQUIRED_MANIFEST_KEYS:
        if key not in manifest:
            failures.append(f"manifest missing required key '{key}'")
    if failures:
        # Can't check the rest meaningfully without the base keys.
        return failures

    if expected_monero_pin is not None and manifest["monero_pin"] != expected_monero_pin:
        failures.append(
            f"monero_pin mismatch: manifest has '{manifest['monero_pin']}', repo pin is '{expected_monero_pin}'"
        )

    tip_timestamp = manifest["tip_timestamp"]
    if tip_timestamp >= SHADOW_EPOCH:
        failures.append(
            f"tip_timestamp {tip_timestamp} is not before the Shadow epoch {SHADOW_EPOCH}"
        )
    else:
        gap = SHADOW_EPOCH - tip_timestamp
        if gap > MAX_TIP_GAP_SECONDS:
            failures.append(
                f"tip is {gap}s before the Shadow epoch, exceeds the {MAX_TIP_GAP_SECONDS}s max gap"
            )

    # Manifests written before 2026-09-29 have no d_next_at_tip; skip the gate.
    d_next, d0 = manifest.get("d_next_at_tip"), manifest.get("D0")
    if d_next is not None and d0 and abs(d_next - d0) / d0 > D_NEXT_TOLERANCE:
        failures.append(
            f"next-block difficulty at the tip is {d_next}, {(d_next - d0) / d0 * 100:+.1f}% vs D0 {d0} "
            f"(tolerance {D_NEXT_TOLERANCE * 100:.0f}%): consumers would start off-equilibrium"
        )

    return failures


def cmd_verify(args: argparse.Namespace) -> int:
    preset_dir = Path(args.preset)
    manifest = load_manifest(preset_dir)
    failures = verify_manifest(manifest, expected_monero_pin=_read_monero_pin())
    if failures:
        for f in failures:
            print(f"FAIL: {f}")
        return 1
    print(f"PASS: {preset_dir} (height={manifest['height']}, D0={manifest['D0']})")
    return 0


# --------------------------------------------------------------------------
# fund
# --------------------------------------------------------------------------

def expand_agents(spec: str) -> list:
    """"user-{001..003},alice" -> ["user-001", "user-002", "user-003", "alice"]"""
    names: list = []
    for part in filter(None, (p.strip() for p in spec.split(","))):
        parsed = parse_range_pattern(part)
        if parsed is None:
            names.append(part)
        else:
            prefix, fmt, first, last = parsed
            names += [prefix + fmt.format(i) for i in range(first, last + 1)]
    if not names or len(set(names)) != len(names):
        raise ChainSnapshotError(f"--agents {spec!r} names no agents, or one twice")
    return names


def coins_per_agent(txs: int, agents: int) -> int:
    """Two coins per tx: a tx can spend two, and its change is locked until
    more blocks are mined. Rounded up to whole batches."""
    each = 2 * -(-txs // agents)
    return -(-each // FUND_BATCH) * FUND_BATCH


def cmd_fund(args: argparse.Namespace) -> int:
    agents = expand_agents(args.agents)
    if args.txs < 1:
        raise ChainSnapshotError("--txs must be at least 1")
    each = coins_per_agent(args.txs, len(agents))
    out = Path(args.out).resolve()
    if out.exists():
        raise ChainSnapshotError(f"{out} already exists")
    if shutil.which("faketime") is None:
        raise ChainSnapshotError("the faketime program is missing (apt install faketime)")
    print(f"{each} coins for each of {len(agents)} agents, "
          f"{each * len(agents) + FUND_UNLOCK_BLOCKS} blocks", flush=True)

    with tempfile.TemporaryDirectory(prefix="monerosim-fund-") as tmp:
        work = Path(tmp)
        (work / "wallets").mkdir()
        rpc_port, wallet_port = _free_port(), _free_port()
        # Both programs get the old date: a wallet skips blocks from before it was
        # created. A fake monotonic clock would make monero-wallet-rpc hang.
        clock = ["faketime", FUND_CLOCK]
        env = {**os.environ, "TZ": "UTC", "FAKETIME_DONT_FAKE_MONOTONIC": "1",
               "DONT_FAKE_MONOTONIC": "1"}
        node = _start_daemon(Path(args.binary), work / "node", rpc_port, _free_port(),
                             work / "monerod.log", ["--fixed-difficulty", "1", "--no-zmq"],
                             prefix=clock, env=env)
        wallet = None
        try:
            _wait_for_rpc(rpc_port, node, name="monerod")
            with open(work / "wallet.log", "ab") as log:
                wallet = subprocess.Popen(
                    [*clock, str(args.wallet_binary), "--daemon-address", f"127.0.0.1:{rpc_port}",
                     "--trusted-daemon", "--allow-mismatched-daemon-version", "--disable-rpc-login",
                     "--rpc-bind-port", str(wallet_port), "--wallet-dir", str(work / "wallets")],
                    stdout=log, stderr=subprocess.STDOUT, env=env, start_new_session=True)
            _wait_for_rpc(wallet_port, wallet, method="get_version", name="monero-wallet-rpc")

            def wallet_call(method: str, **params: Any) -> Any:
                return _rpc_call(wallet_port, method, params, timeout=300)

            address = {}
            for a in agents:
                wallet_call("create_wallet", filename=f"{a}_wallet", language="English")
                address[a] = wallet_call("get_address")["address"]
                wallet_call("close_wallet")
            # Agents take turns, so each one's coins are spread over the chain.
            turns = agents * (each // FUND_BATCH)
            turns += [agents[0]] * (FUND_UNLOCK_BLOCKS // FUND_BATCH)
            for a in turns:
                _rpc_call(rpc_port, "generateblocks", {
                    "amount_of_blocks": FUND_BATCH, "wallet_address": address[a],
                    "starting_nonce": 0}, timeout=300)
            for a in agents:
                wallet_call("open_wallet", filename=f"{a}_wallet")
                wallet_call("refresh")
                if wallet_call("get_balance")["unlocked_balance"] == 0:
                    raise ChainSnapshotError(f"{a} has no coins to spend")
                wallet_call("close_wallet")
            tip = _rpc_call(rpc_port, "get_last_block_header")["block_header"]
            gap = SHADOW_EPOCH - tip["timestamp"]
            if not 0 < gap <= MAX_TIP_GAP_SECONDS:
                raise ChainSnapshotError(f"the tip is {gap}s before the Shadow epoch, must be "
                                         f"1..{MAX_TIP_GAP_SECONDS} (too many blocks?)")
        finally:
            # faketime does not pass signals on: ask the programs themselves to stop.
            if wallet is not None:
                _stop_by_rpc(wallet, lambda: _rpc_call(wallet_port, "stop_wallet"))
            _stop_by_rpc(node, lambda: requests.get(
                f"http://127.0.0.1:{rpc_port}/stop_daemon", timeout=RPC_TIMEOUT_S))

        lmdb = out / "chain" / "fake" / "lmdb"
        lmdb.mkdir(parents=True)
        shutil.copy(work / "node" / "fake" / "lmdb" / "data.mdb", lmdb)
        for a in agents:
            dest = out / "wallets" / a
            dest.mkdir(parents=True)
            for suffix in ("", ".keys"):
                shutil.copy(work / "wallets" / f"{a}_wallet{suffix}", dest)
    manifest = {
        "kind": "funded",
        "height": tip["height"],
        "hf_schedule": None,
        "network_id": NETWORK_ID,
        "tip_timestamp": tip["timestamp"],
        "tip_hash": tip["hash"],
        "agents": len(agents),
        "coins_per_agent": each,
        "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(f"Wrote {out}: height {tip['height']}, {len(agents)} funded wallets")
    return 0


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="command", required=True)

    p_export = sub.add_parser("export", help="dump a generator run's chain into a preset")
    p_export.add_argument("--data-dir", required=True, help="a generator run's monerod data dir (read-only)")
    p_export.add_argument("--out", required=True, help="output preset directory (e.g. chain_snapshots/h50/)")
    p_export.add_argument("--total-hashrate", type=float, required=True, help="sum of generator miners' h/s")
    p_export.add_argument("--d0", type=int, required=True, dest="d0", help="the generator's target equilibrium difficulty")
    p_export.add_argument("--generated-by", required=True, help="run id or label recorded in the manifest")
    p_export.add_argument("--hf-schedule", default=None, help="the --fakechain-hard-forks string used, if any")
    p_export.add_argument("--binary", default=str(DEFAULT_BINARY), help="monerod-sim binary to drive")
    p_export.set_defaults(func=cmd_export)

    p_build = sub.add_parser("build-template", help="materialize a preset into a cached LMDB data dir")
    p_build.add_argument("--preset", required=True, help="preset directory (e.g. chain_snapshots/h50/)")
    p_build.add_argument("--cache-root", default=str(DEFAULT_CACHE_ROOT), help="cache root directory")
    p_build.add_argument("--binary", default=str(DEFAULT_BINARY), help="monerod-sim binary to drive")
    p_build.add_argument(
        "--fixed-difficulty", type=int, default=None,
        help="dev/test only: replay under a constant difficulty matching how the preset was mined "
             "(the real recipe never sets this)",
    )
    p_build.set_defaults(func=cmd_build_template)

    p_fund = sub.add_parser("fund", help="make a chain with one funded wallet per agent (generateblocks mode)")
    p_fund.add_argument("--out", required=True, help="output directory, must not exist")
    p_fund.add_argument("--agents", required=True, help="agents that send, e.g. 'user-{001..050}' or 'alice,bob'")
    p_fund.add_argument("--txs", type=int, required=True, help="txs all agents together send in the run")
    p_fund.add_argument("--binary", default=str(STOCK_BINARY), help="monerod binary to drive")
    p_fund.add_argument("--wallet-binary", default=str(WALLET_BINARY), help="monero-wallet-rpc binary to drive")
    p_fund.set_defaults(func=cmd_fund)

    p_verify = sub.add_parser("verify", help="check a preset's manifest")
    p_verify.add_argument("--preset", required=True, help="preset directory (e.g. chain_snapshots/h50/)")
    p_verify.set_defaults(func=cmd_verify)

    return ap


def main(argv=None) -> int:
    ap = build_parser()
    args = ap.parse_args(argv)
    try:
        return args.func(args)
    except ChainSnapshotError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
