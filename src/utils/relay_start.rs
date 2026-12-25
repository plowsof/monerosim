//! `general.relay_start_group` and `general.relay_rpc_ssl`: quicker start-up of
//! relays, the agents that run a daemon and nothing else.

use crate::config::{AgentConfig, Config, OptionValue};
use crate::utils::duration::parse_duration_to_seconds;

const RPC_SSL: &str = "rpc-ssl";

fn sets_rpc_ssl(agent: &AgentConfig) -> bool {
    agent.daemon_options.as_ref().is_some_and(|o| o.contains_key(RPC_SSL))
        || agent.daemon_args.as_ref().is_some_and(|a| a.iter().any(|x| x.contains("--rpc-ssl")))
}

/// Write both settings into the relays' own options. Relays with daemon phases
/// are left alone: their phases carry their own times and arguments.
pub fn apply(config: &mut Config) -> Result<(), String> {
    let group = config.general.relay_start_group;
    let no_ssl = !config.general.relay_rpc_ssl;
    if group == 0 {
        return Err("general.relay_start_group must be at least 1".to_string());
    }
    if no_ssl {
        if let Some((id, _)) = config.agents.agents.iter().find(|(_, a)| a.has_remote_daemon()) {
            return Err(format!(
                "general.relay_rpc_ssl is false but the wallet of '{id}' uses another node's \
                 daemon, and would stall if that node is a relay"
            ));
        }
    }
    let default_set =
        config.general.daemon_defaults.as_ref().is_some_and(|d| d.contains_key(RPC_SSL));
    let mut relays = Vec::new();
    for (id, agent) in config.agents.agents.iter_mut() {
        if !agent.is_daemon_only() || agent.has_daemon_phases() {
            continue;
        }
        if no_ssl && !default_set && !sets_rpc_ssl(agent) {
            agent
                .daemon_options
                .get_or_insert_with(Default::default)
                .insert(RPC_SSL.to_string(), OptionValue::String("disabled".to_string()));
        }
        if let Some(start) = &agent.start_time {
            relays.push((parse_duration_to_seconds(start)?, id.clone(), start.clone()));
        }
    }
    relays.sort();
    for relays in relays.chunks(group) {
        for (_, id, _) in relays {
            if let Some(agent) = config.agents.agents.get_mut(id) {
                agent.start_time = Some(relays[0].2.clone());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const YAML: &str = "general:
  stop_time: 30m
network:
  path: x.gml
  peer_mode: Dynamic
agents:
  user-001: {daemon: monerod, wallet: monero-wallet-rpc, start_time: 5s}
  relay-001: {daemon: monerod, start_time: 60s}
  relay-002: {daemon: monerod, start_time: 63s}
  relay-003: {daemon: monerod, start_time: 2m, daemon_options: {rpc-ssl: autodetect}}
";

    fn config(general: &str, agents: &str) -> Config {
        let yaml = YAML.replace("  stop_time: 30m\n", &format!("  stop_time: 30m\n{general}"));
        serde_yaml::from_str(&(yaml + agents)).unwrap()
    }

    fn start(c: &Config, id: &str) -> String {
        c.agents.agents[id].start_time.clone().unwrap()
    }

    #[test]
    fn changes_nothing_by_default() {
        let mut c = config("", "");
        let before = serde_yaml::to_string(&c).unwrap();
        apply(&mut c).unwrap();
        assert_eq!(before, serde_yaml::to_string(&c).unwrap());
    }

    #[test]
    fn starts_relays_in_groups() {
        let mut c = config("  relay_start_group: 2\n", "");
        apply(&mut c).unwrap();
        assert_eq!(start(&c, "user-001"), "5s");
        assert_eq!(start(&c, "relay-001"), "60s");
        assert_eq!(start(&c, "relay-002"), "60s");
        assert_eq!(start(&c, "relay-003"), "2m");
    }

    #[test]
    fn rpc_ssl_goes_off_on_relays_only() {
        let mut c = config("  relay_rpc_ssl: false\n", "");
        apply(&mut c).unwrap();
        let ssl = |id: &str| {
            c.agents.agents[id].daemon_options.as_ref().and_then(|o| o.get(RPC_SSL)).cloned()
        };
        assert!(ssl("user-001").is_none());
        assert_eq!(ssl("relay-001"), Some(OptionValue::String("disabled".to_string())));
        assert_eq!(ssl("relay-003"), Some(OptionValue::String("autodetect".to_string())));
    }

    #[test]
    fn refuses_a_group_of_zero_and_wallets_on_other_nodes() {
        assert!(apply(&mut config("  relay_start_group: 0\n", "")).is_err());
        let wallet_only =
            "  user-002: {daemon: {address: auto}, wallet: monero-wallet-rpc, start_time: 5s}\n";
        assert!(apply(&mut config("  relay_rpc_ssl: false\n", wallet_only)).is_err());
        assert!(apply(&mut config("", wallet_only)).is_ok());
    }
}
