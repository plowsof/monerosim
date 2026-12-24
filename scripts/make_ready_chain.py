#!/usr/bin/env python3
"""Make a small regtest chain whose coins already belong to the simulated wallets.   usage: make_ready_chain.py OUT MONEROD WALLET_RPC [--users 50] [--txs 2000]
OUT/chain is a monerod data dir and OUT/wallets/<agent>/ the wallets. Run it as: faketime '1999-12-31 23:50:00' scripts/make_ready_chain.py ...
because Shadow's clock starts there and nodes reject blocks from the future."""
import argparse, json, shutil, signal, subprocess, time, urllib.request
from pathlib import Path
p = argparse.ArgumentParser()
p.add_argument("out", type=Path); p.add_argument("monerod"); p.add_argument("wallet_rpc")
p.add_argument("--users", type=int, default=50); p.add_argument("--txs", type=int, default=1000, help="txs the whole test will send; gives every user enough coins for its share")
p.add_argument("--each", type=int, help="coins per user, instead of --txs")
a = p.parse_args()
# A tx can spend two coins, and its change stays locked while no blocks are made. One coin is one block.
each = a.each or 2 * -(-a.txs // a.users)
each = -(-each // 10) * 10
print(f"{each} coins for each of {a.users} users, {each * a.users + 100} blocks", flush=True)
out = a.out.resolve(); work = out / "work"; work.mkdir(parents=True)
procs = []
def start(name, *cmd):
    procs.append(subprocess.Popen(cmd, stdout=open(out / f"{name}.log", "w"), stderr=subprocess.STDOUT)); return procs[-1]
def rpc(port, method, params={}):
    req = urllib.request.Request(f"http://127.0.0.1:{port}/json_rpc", json.dumps(dict(jsonrpc="2.0", id="0", method=method, params=params)).encode(),
                                 {"Content-Type": "application/json"})
    r = json.load(urllib.request.urlopen(req, timeout=120))
    if "error" in r: raise SystemExit(f"{method}: {r['error']}")
    return r["result"]
def wait(port, method):
    for _ in range(120):
        try: return rpc(port, method)
        except (OSError, ValueError): time.sleep(.5)
    raise SystemExit(f"nothing answers on port {port}")
def stop(x):
    if x.poll() is None: x.send_signal(signal.SIGINT)
    x.wait(60)
try:
    node = start("monerod", a.monerod, "--regtest", "--keep-fakechain", "--offline", "--fixed-difficulty", "1", "--non-interactive", "--no-igd", "--no-zmq",
                 "--p2p-bind-ip", "127.0.0.1", "--p2p-bind-port", "39180", "--rpc-bind-port", "39181", "--data-dir", str(out / "node"))
    wait(39181, "get_info")
    wallet = start("wallet", a.wallet_rpc, "--daemon-address", "127.0.0.1:39181", "--trusted-daemon", "--allow-mismatched-daemon-version",
                   "--rpc-bind-port", "39183", "--disable-rpc-login", "--wallet-dir", str(work))
    wait(39183, "get_version")
    names = [f"user-{i:03d}" for i in range(1, a.users + 1)]; addr = {}
    for n in names:
        rpc(39183, "create_wallet", dict(filename=f"{n}_wallet", language="English"))
        addr[n] = rpc(39183, "get_address")["address"]; rpc(39183, "close_wallet")
    # Users take turns, 10 blocks at a time. The last 100 blocks make every earlier coin spendable.
    for n in names * (each // 10) + [names[0]] * 10:
        rpc(39181, "generateblocks", dict(amount_of_blocks=10, wallet_address=addr[n], starting_nonce=0))
    low = 1e9
    for n in names:
        rpc(39183, "open_wallet", dict(filename=f"{n}_wallet")); rpc(39183, "refresh")
        low = min(low, rpc(39183, "get_balance")["unlocked_balance"] / 1e12); rpc(39183, "close_wallet")
        d = out / "wallets" / n; d.mkdir(parents=True)
        for f in work.glob(f"{n}_wallet*"): shutil.copy(f, d)
    tip = rpc(39181, "get_last_block_header")["block_header"]
    print(f"height {tip['height']}, tip dated {time.strftime('%F %T', time.gmtime(tip['timestamp']))}, poorest wallet {low:.0f} XMR spendable")
finally:
    for x in reversed(procs): stop(x)
shutil.copytree(out / "node" / "fake" / "lmdb", out / "chain" / "fake" / "lmdb", ignore=shutil.ignore_patterns("lock.mdb"))
