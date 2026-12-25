//! general.mining.fake_pow: every daemon gets --sim-fake-pow and monerod-sim.

use monerosim::{config_loader, orchestrator};
use tempfile::TempDir;

const AGENTS: &str = "network:
  path: gml_processing/1200_nodes_caida_with_loops.gml
  peer_mode: Dynamic
agents:
  miner-001:
    daemon: monerod
    wallet: monero-wallet-rpc
    script: agents.autonomous_miner
    hashrate: 100
    start_time: 0s
  relay-001:
    daemon: monerod
    start_time: 30s
";

fn generate(general: &str, agents: &str) -> Result<String, String> {
    std::env::set_var("MONEROSIM_SKIP_SIM_BINARY_CHECK", "1");
    let tmp = TempDir::new().unwrap();
    let input = tmp.path().join("in.yaml");
    let output = tmp.path().join("shadow_agents.yaml");
    std::fs::create_dir_all(tmp.path().join("scripts")).unwrap();
    std::fs::create_dir_all(tmp.path().join("shared")).unwrap();
    std::fs::write(&input, format!("general:\n  stop_time: 30m\n{general}{agents}")).unwrap();
    let mut config = config_loader::load_config(&input).map_err(|e| format!("{e:#}"))?;
    config.general.shared_dir = tmp.path().join("shared").to_string_lossy().to_string();
    orchestrator::generate_agent_shadow_config(&config, &output).map_err(|e| format!("{e:#}"))?;
    Ok(std::fs::read_to_string(&output).unwrap())
}

#[test]
fn off_by_default() {
    let out = generate("", AGENTS).unwrap();
    assert!(!out.contains("sim-fake-pow") && !out.contains("monerod-sim"));
}

#[test]
fn reaches_every_daemon() {
    let out = generate("  mining:\n    fake_pow: true\n", AGENTS).unwrap();
    let daemons = out.matches("--p2p-bind-ip").count();
    assert!(daemons >= 2);
    assert_eq!(out.matches("--sim-fake-pow").count(), daemons);
    assert!(!out.contains("bin/monerod\n"), "a daemon still runs stock monerod");
}

#[test]
fn refuses_native_mining() {
    let err = generate("  mining:\n    mode: native\n    fake_pow: true\n", AGENTS).unwrap_err();
    assert!(err.contains("fake_pow needs mode: generateblocks"), "{err}");
}

#[test]
fn refuses_the_flag_on_one_node() {
    let one = format!("{AGENTS}    daemon_options:\n      sim-fake-pow: true\n");
    let err = generate("", &one).unwrap_err();
    assert!(err.contains("set general.mining.fake_pow instead"), "{err}");
}
