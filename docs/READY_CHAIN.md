# Ready chain

A run in the default `generateblocks` mode needs hours of simulated time before wallets can spend: coins have to be mined,
mature and be paid out. A ready chain skips that. It is a small regtest chain whose coins already belong to the simulated wallets.

Make one (needs the `faketime` program: Shadow's clock starts at 2000-01-01, so the blocks must be dated before it):

```bash
python3 scripts/make_ready_chain.py ~/ready-chain MONEROD MONERO_WALLET_RPC --users 50 --txs 2000
```

`--users` is the number of agents that send, and `--txs` how many txs they send together in the whole test. The script gives
each user two coins per tx, because a tx can spend two and its change stays locked while no blocks are made.

Use it:

```bash
MONEROSIM_READY_CHAIN=~/ready-chain ./run_sim.sh --config CONFIG
```

- `chain/` is copied into the data dir of every daemon.
- `wallets/<agent>/` is copied into the wallet dir of the agent with that name (`user-001`, `user-002`, ...).
- Without the variable nothing changes.

The scenario can then leave out the miner distributor and let users send a few minutes after the nodes have connected.

## Blocks during the run

The ready chain was mined in minutes, so nodes would ask for a high difficulty and the miners would slow down to compensate.
For a block about every two minutes, set these:

```yaml
general:
  daemon_defaults:
    fixed-difficulty: 1
agents:
  miner-001:
    script: agents.autonomous_miner
    attributes:
      daa_window: "0"
```
