//! Facts about EVE Frontier's Stillness server on Sui testnet.

/// Sui testnet, as `chainIdentifier` reports it.
pub const CHAIN_ID: &str = "69WiPg3DAQiwdxfncX6wYQ2siKwAe6L9BZthQea3JNMD";
pub const DEFAULT_ENDPOINT: &str = "https://graphql.testnet.sui.io/graphql";
/// Cycle 8 began at checkpoint 418205127 (2026-12-15 10:55:29 UTC).
pub const CYCLE8_START: u64 = 418_205_000;
/// The game server's wallet; every other sender is a player.
pub const SERVER: &str = "0x87efada1ce85bf7fa6c7eff64355f7de19f7a67203897e002d2813f7f9c6e690";

/// Original addresses of the game's packages, from evefrontier/world-contracts. Every game transaction calls a
/// version of `core`; the names label the frozen event files.
pub const PACKAGES: &[(&str, &str)] = &[
    ("character", "0xb7e1d0005ca7a53bb38ed60070738dd03372440c4e0a09d43987e7dc46349c12"),
    ("core", "0x69391a9f041505d76bca1377f013a71c3330512925a2ba8b66585cd459a63c68"),
    ("creation", "0xb62f90d0907fc4a76d94b8ff3446ef17f44a203663c6d85945ed54d628042281"),
    ("currency", "0x6650288590f434ffcd4d12b00486980cfd686d70da31c72e115847b199dea363"),
    ("generic_module", "0xb97572a176f61aee470d4bd663b90ff5e81e1c3992a36d62f0aca70597661837"),
    ("inventory", "0x08f6ccd3c9759f6982d9275d4300315f4d3daf58db106435efb344498b5da53d"),
    ("killmail", "0x28b3e4df4b981306ca71d4553987ec59fa528c24061ceb53bcaeb86ac4efc6a6"),
    ("metadata", "0x2feb4f4e7ddadb053c445426e5104d2482b64f2f8b3803c914cf4974da3b0254"),
    ("power", "0x83d87ac49045b7a439fb03ea9453bbfa75b783a733a13ae90145fed943e2c72f"),
    ("variant", "0x36c569fed82d786c3fe6edc31e85252df8d6ac585da471f86c2a2b04aeaafc4f"),
];

pub fn core_package() -> &'static str {
    PACKAGES.iter().find(|(n, _)| *n == "core").unwrap().1
}

pub fn package_name(address: &str) -> Option<&'static str> {
    PACKAGES.iter().find(|(_, a)| *a == address).map(|(n, _)| *n)
}
