# Ready chain

A run in the default `generateblocks` mode needs hours of simulated time before wallets can spend: coins have to be mined,
mature and be paid out. A ready chain skips that. It is a small regtest chain whose coins already belong to the simulated wallets.

Make one (needs `faketime`, because Shadow's clock starts at 2000-01-01):

```bash
faketime '1999-12-31 23:50:00' python3 scripts/make_ready_chain.py ~/ready-chain MONEROD MONERO_WALLET_RPC --users 50
```

Use it:

```bash
MONEROSIM_READY_CHAIN=~/ready-chain ./run_sim.sh --config CONFIG
```

- `chain/` is copied into the data dir of every daemon.
- `wallets/<agent>/` is copied into the wallet dir of the agent with that name (`user-001`, `user-002`, ...).
- Without the variable nothing changes.

The scenario can then leave out the miner distributor and let users send a few minutes after the nodes have connected.
