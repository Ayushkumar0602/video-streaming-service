use std::path::Path;

use stream_core::AppConfig;

#[test]
fn example_config_loads_and_validates_against_app_config() {
    let example_path = Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../stream.example.toml"
    ));

    let cfg = AppConfig::load(Some(example_path))
        .expect("stream.example.toml must exist, parse, and validate");

    cfg.validate()
        .expect("stream.example.toml must satisfy all validation invariants");

    assert_eq!(cfg, AppConfig::default());
    assert_eq!(cfg.resolve_profiles().unwrap().len(), 4);
}
