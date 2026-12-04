use super::*;
use std::{str::FromStr, sync::Mutex};

/// A V2-shaped synthetic position: module 1, arbitrary base, outcome 1.
fn v2_token() -> U256 {
    (U256::from(1u8) << MODULE_SHIFT) | U256::from(0xabcdef01u64) << 8 | U256::from(1u8)
}

fn owner() -> Address {
    Address::from_str("0x00000000000000000000000000000000000000aa").unwrap()
}

#[derive(Default)]
struct Fake {
    chain: Vec<&'static str>,
    results: Vec<Result<Value, String>>,
    calls: Mutex<Vec<(usize, String, Value)>>,
}

impl Fake {
    fn new(endpoints: usize) -> Self {
        Self {
            chain: vec![POLYGON_CHAIN_ID; endpoints],
            results: (0..endpoints)
                .map(|_| Ok(json!(format!("0x{:064x}", 0))))
                .collect(),
            calls: Mutex::new(Vec::new()),
        }
    }

    fn methods(&self) -> Vec<(usize, String)> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .map(|(endpoint, method, _)| (*endpoint, method.clone()))
            .collect()
    }
}

#[async_trait]
impl JsonRpc for Fake {
    fn endpoints(&self) -> usize {
        self.results.len()
    }

    async fn call(&self, endpoint: usize, method: &str, params: Value) -> Result<Value, String> {
        self.calls
            .lock()
            .unwrap()
            .push((endpoint, method.to_owned(), params));
        match method {
            "eth_chainId" => Ok(json!(self.chain[endpoint])),
            "eth_call" => self.results[endpoint].clone(),
            _ => Err("unexpected method".into()),
        }
    }
}

fn build(fake: Fake) -> (V2PositionReader, Arc<Fake>) {
    let fake = Arc::new(fake);
    (V2PositionReader::with_rpc(fake.clone(), owner()), fake)
}

#[tokio::test]
async fn balance_reads_erc1155_balance_of_with_six_decimals() {
    let mut fake = Fake::new(1);
    fake.results[0] = Ok(json!(format!("0x{:064x}", 25_123_400u64)));
    let (reader, fake) = build(fake);

    assert_eq!(
        reader.balance(v2_token()).await.unwrap(),
        Decimal::from_str("25.1234").unwrap()
    );

    let calls = fake.calls.lock().unwrap();
    let (_, method, params) = &calls[1];
    assert_eq!(method, "eth_call");
    assert_eq!(params[0]["to"], POSITION_MANAGER);
    assert_eq!(params[1], "latest");
    let expected = format!(
        "0x00fdd58e{}{}",
        format_args!("{:0>64}", "aa"),
        format_args!("{:064x}", v2_token())
    );
    assert_eq!(params[0]["data"], expected);
}

#[tokio::test]
async fn zero_is_returned_only_for_a_real_zero_word() {
    let (reader, _) = build(Fake::new(1));
    assert_eq!(reader.balance(v2_token()).await.unwrap(), Decimal::ZERO);
}

#[tokio::test]
async fn malformed_results_are_errors_never_zero() {
    for bad in [
        json!("0x"), // call to an address without code
        json!(format!("0x{}", "0".repeat(63))),
        json!(format!("0x{}", "0".repeat(128))),
        json!(format!("0x{}", "g".repeat(64))),
        json!(42),
        json!(format!("0x{}", "f".repeat(64))), // out of range
    ] {
        let mut fake = Fake::new(1);
        fake.results[0] = Ok(bad.clone());
        let (reader, _) = build(fake);
        assert!(reader.balance(v2_token()).await.is_err(), "{bad}");
    }
}

#[tokio::test]
async fn latency_second_read_starts_on_last_successful_endpoint() {
    let mut fake = Fake::new(2);
    fake.results[0] = Err("unavailable".into());
    let (reader, fake) = build(fake);
    reader.balance(v2_token()).await.unwrap();
    fake.calls.lock().unwrap().clear();
    reader.balance(v2_token()).await.unwrap();
    assert_eq!(fake.methods(), vec![(1, "eth_call".to_owned())]);
}

#[tokio::test]
async fn a_failed_endpoint_falls_over_and_all_failures_stay_errors() {
    let mut fake = Fake::new(2);
    fake.results[0] = Err("eth_call transport failure".into());
    fake.results[1] = Ok(json!(format!("0x{:064x}", 2_000_000u64)));
    let (reader, _) = build(fake);
    assert_eq!(reader.balance(v2_token()).await.unwrap(), Decimal::from(2));

    let mut fake = Fake::new(2);
    fake.results[0] = Err("eth_call transport failure".into());
    fake.results[1] = Ok(json!("0x"));
    let (reader, _) = build(fake);
    let error = reader.balance(v2_token()).await.unwrap_err();
    assert!(
        error.contains("endpoint 0") && error.contains("endpoint 1"),
        "{error}"
    );
}

#[tokio::test]
async fn a_non_polygon_endpoint_is_never_asked_for_a_balance() {
    let mut fake = Fake::new(1);
    fake.chain[0] = "0x1";
    let (reader, fake) = build(fake);
    assert!(reader.balance(v2_token()).await.is_err());
    assert_eq!(fake.methods(), vec![(0, "eth_chainId".to_owned())]);
}

#[tokio::test]
async fn the_chain_is_verified_once_per_endpoint() {
    let (reader, fake) = build(Fake::new(1));
    reader.balance(v2_token()).await.unwrap();
    reader.balance(v2_token()).await.unwrap();
    assert_eq!(
        fake.methods(),
        vec![
            (0, "eth_chainId".to_owned()),
            (0, "eth_call".to_owned()),
            (0, "eth_call".to_owned()),
        ]
    );
}

#[tokio::test]
async fn non_v2_shaped_tokens_are_refused_without_a_query() {
    let (reader, fake) = build(Fake::new(1));
    for token in [
        U256::from(123_456u64),
        U256::from(3u8) << MODULE_SHIFT, // combinatorial module
    ] {
        assert!(reader.balance(token).await.is_err());
    }
    assert!(fake.methods().is_empty());
}

#[test]
fn v2_shape_is_module_one_or_two() {
    assert!(has_v2_position_shape(v2_token()));
    assert!(has_v2_position_shape(U256::from(2u8) << MODULE_SHIFT));
    assert!(!has_v2_position_shape(U256::from(3u8) << MODULE_SHIFT));
    assert!(!has_v2_position_shape(U256::from(123_456u64)));
}

#[test]
fn config_accepts_one_to_three_distinct_https_endpoints() {
    assert!(V2PositionReader::from_value(None, owner())
        .unwrap()
        .is_none());
    assert!(V2PositionReader::from_value(Some("  "), owner())
        .unwrap()
        .is_none());
    for bad in [
        "http://rpc.invalid",
        "https://a.invalid,https://a.invalid",
        "https://a.invalid,https://b.invalid,https://c.invalid,https://d.invalid",
        "https://a.invalid,",
    ] {
        assert!(
            V2PositionReader::from_value(Some(bad), owner()).is_err(),
            "{bad}"
        );
    }
    let reader = V2PositionReader::from_value(
        Some("https://a.invalid/key-secret, https://b.invalid"),
        owner(),
    )
    .unwrap()
    .unwrap();
    let debug = format!("{reader:?}");
    assert!(
        !debug.contains("key-secret") && debug.contains("endpoints: 2"),
        "{debug}"
    );
}

/// Pinned so a typo in either constant cannot silently read another
/// contract or selector.
#[cfg(feature = "intl_clob")]
#[test]
fn constants_match_the_abi() {
    use alloy::primitives::keccak256;
    assert_eq!(
        &keccak256("balanceOf(address,uint256)")[..4],
        &[0x00, 0xfd, 0xd5, 0x8e]
    );
    assert_eq!(
        Address::from_str(POSITION_MANAGER)
            .unwrap()
            .to_checksum(None),
        POSITION_MANAGER
    );
}
