//! `venue-probe <token-id>...`: strict read-only venue diagnostic (EXEC-31).
//!
//! For each token it prints what the venue returns for the reads V2-market
//! trading depends on: market protocol version, tick size, neg-risk flag,
//! fee parameters, the authenticated conditional balance/allowances, and the
//! engine's strict position read (PositionManager for V2 markets, ADR 0006).
//! It never takes the engine lock, never writes the database and has no order
//! path. Each read is reported independently; an error is printed as an
//! error, never as a zero.
use polycopy_engine::copytrading::PersistentError;
use polycopy_engine::venue::intl_clob::{OutcomeTokenId, StrictTokenBalanceReader};
use polycopy_engine::venue::intl_clob_exec::IntlClobCopyAdapter;
use polymarket_client_sdk_v2::clob::types::{request::BalanceAllowanceRequest, AssetType};
use polymarket_client_sdk_v2::types::U256;
use std::str::FromStr;

pub async fn run() -> Result<(), PersistentError> {
    let tokens: Vec<String> = std::env::args().skip(2).collect();
    if tokens.is_empty() || tokens.len() > 10 {
        return Err(PersistentError::Config(
            "venue-probe requires 1 to 10 decimal token ids".to_owned(),
        ));
    }
    let parsed = tokens
        .iter()
        .map(|raw| {
            if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
                return Err(PersistentError::Config(format!("invalid token id: {raw}")));
            }
            U256::from_str(raw)
                .map_err(|_| PersistentError::Config(format!("invalid token id: {raw}")))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let adapter = IntlClobCopyAdapter::from_env().await.map_err(|error| {
        PersistentError::Config(format!("authenticated venue setup failed: {error}"))
    })?;
    let client = adapter.client();
    println!(
        "v2_position_source {}",
        if adapter.read_adapter().has_v2_positions() {
            "configured"
        } else {
            "unset"
        }
    );
    println!(
        "v2_orders {}",
        if adapter.v2_orders_enabled() {
            "sign"
        } else {
            "refuse"
        }
    );
    for token in parsed {
        println!("token {token}");
        println!("  module_byte {}", token >> 248usize);
        match client.market_version(token).await {
            Ok(version) => println!("  market_version {version:?}"),
            Err(error) => println!("  market_version ERROR {error}"),
        }
        match client.tick_size(token).await {
            Ok(tick) => println!("  tick_size {:?}", tick.minimum_tick_size),
            Err(error) => println!("  tick_size ERROR {error}"),
        }
        match client.neg_risk(token).await {
            Ok(neg_risk) => println!("  neg_risk {}", neg_risk.neg_risk),
            Err(error) => println!("  neg_risk ERROR {error}"),
        }
        match client.fee_info(token).await {
            Ok(fee) => println!("  fee rate={} exponent={}", fee.rate, fee.exponent),
            Err(error) => println!("  fee ERROR {error}"),
        }
        let request = BalanceAllowanceRequest::builder()
            .asset_type(AssetType::Conditional)
            .token_id(token)
            .build();
        match client.balance_allowance(request).await {
            Ok(response) => {
                println!("  conditional_balance_atomic {}", response.balance);
                println!("  aggregate_allowance {:?}", response.allowance);
                let mut allowances: Vec<_> = response
                    .allowances
                    .iter()
                    .map(|(exchange, value)| format!("{exchange:#x}={value}"))
                    .collect();
                allowances.sort();
                println!("  allowances {allowances:?}");
            }
            Err(error) => println!("  conditional_balance ERROR {error}"),
        }
        let strict =
            OutcomeTokenId::from_str(&token.to_string()).map_err(|error| error.to_string());
        match strict {
            Ok(id) => match adapter.read_adapter().position_for_token_strict(&id).await {
                Ok(position) => println!("  strict_position {position}"),
                Err(error) => println!("  strict_position ERROR {error}"),
            },
            Err(error) => println!("  strict_position ERROR {error}"),
        }
    }
    Ok(())
}
