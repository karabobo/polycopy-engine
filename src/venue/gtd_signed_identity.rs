//! Derive the exact Polygon verifying contract (CTF Exchange V2, or Exchange V3
//! for V2-market position orders) from a persisted wire envelope.
use crate::{
    venue::execution_contract::PreparedOrderEnvelope,
    venue::{
        gtd_chain_evidence::EXCHANGES,
        order_hash::{expected_order_id, ExchangeAddresses},
    },
};
use alloy::primitives::{Address, B256, U256};
use polymarket_client_sdk_v2::{
    clob::types::{OrderPayload, OrderV2},
    POLYGON,
};
use std::str::FromStr;

pub fn verify_v2_identity(
    envelope: &PreparedOrderEnvelope,
    funder: &str,
    neg_risk: bool,
) -> Result<String, String> {
    let fail = || "persisted signed V2 identity mismatch or unsupported format".to_owned();
    if envelope.order_type != "GTD" || envelope.side != "BUY" || !envelope.post_only {
        return Err(fail());
    }
    let signed: serde_json::Value =
        serde_json::from_str(&envelope.signed_order_json).map_err(|_| fail())?;
    let body = signed.get("order").ok_or_else(fail)?;
    if signed["orderType"] != "GTD"
        || signed["postOnly"] != true
        || body.get("timestamp").is_none()
        || body.get("metadata").is_none()
        || body.get("builder").is_none()
        || body.get("taker").is_some()
    {
        return Err(fail());
    }
    let field = |name: &str| {
        body.get(name)
            .and_then(serde_json::Value::as_str)
            .ok_or_else(fail)
    };
    let uint = |name: &str| U256::from_str(field(name)?).map_err(|_| fail());
    let mut order = OrderV2::default();
    order.salt = U256::from(body["salt"].as_u64().ok_or_else(fail)?);
    order.maker = Address::from_str(field("maker")?).map_err(|_| fail())?;
    order.signer = Address::from_str(field("signer")?).map_err(|_| fail())?;
    order.tokenId = uint("tokenId")?;
    order.makerAmount = uint("makerAmount")?;
    order.takerAmount = uint("takerAmount")?;
    order.timestamp = uint("timestamp")?;
    order.metadata = B256::from_str(field("metadata")?).map_err(|_| fail())?;
    order.builder = B256::from_str(field("builder")?).map_err(|_| fail())?;
    order.side = if body["side"] == "BUY" {
        0
    } else {
        return Err(fail());
    };
    order.signatureType = body["signatureType"]
        .as_u64()
        .ok_or_else(fail)?
        .try_into()
        .map_err(|_| fail())?;
    if order.signatureType > 2
        || order.tokenId.to_string() != envelope.token_id
        || order.maker != Address::from_str(funder).map_err(|_| fail())?
        || body["expiration"].as_str()
            != envelope
                .expires_at
                .as_deref()
                .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
                .map(|v| v.timestamp().to_string())
                .as_deref()
    {
        return Err(fail());
    }
    let config = polymarket_client_sdk_v2::contract_config(POLYGON, neg_risk).ok_or_else(fail)?;
    let expiration = uint("expiration")?;
    let addresses = ExchangeAddresses::from_config(config);
    // V2 and V3 position orders share one wire format; only the EIP-712
    // domain differs. The persisted order ID is the hash the venue accepted,
    // so exactly one domain reproduces it and names the settling contract.
    let candidates = [
        (
            OrderPayload::new(order.clone(), expiration),
            config.exchange_v2,
        ),
        (OrderPayload::new_v3(order, expiration), config.exchange_v3),
    ];
    for (payload, contract) in candidates {
        let Some(contract) = contract else { continue };
        let Ok(actual) = expected_order_id(&payload, &addresses, POLYGON) else {
            continue;
        };
        if !format!("{actual:#x}").eq_ignore_ascii_case(&envelope.expected_taker_order_id) {
            continue;
        }
        let contract_text = format!("{contract:#x}");
        if !EXCHANGES
            .iter()
            .any(|value| value.eq_ignore_ascii_case(&contract_text))
        {
            return Err(fail());
        }
        return Ok(contract_text);
    }
    Err(fail())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venue::gtd_chain_evidence::EXCHANGE_V3;

    const FUNDER: &str = "0x00000000000000000000000000000000000000aa";

    /// A synthetic post-only GTD BUY and its persisted order ID under the
    /// domain `v3` selects (V2 exchange, or Exchange V3).
    fn envelope(neg_risk: bool, v3: bool) -> PreparedOrderEnvelope {
        let expires = 1_800_000_000u64;
        let raw = serde_json::json!({"order":{"salt":42,"maker":FUNDER,"signer":format!("0x{}","b".repeat(40)),
            "tokenId":"900001","makerAmount":"5000000","takerAmount":"10000000","side":"BUY","signatureType":2,
            "signature":format!("0x{}{}1b","1".repeat(64),"2".repeat(64)),"expiration":expires.to_string(),
            "timestamp":"1700000000","metadata":format!("0x{}","0".repeat(64)),"builder":format!("0x{}","0".repeat(64))},
            "orderType":"GTD","owner":"550e8400-e29b-41d4-a716-446655440000","postOnly":true});
        let signed =
            crate::venue::signed_order::reconstruct_signed_order(&raw.to_string()).unwrap();
        let OrderPayload::V2(payload) = &signed.payload else {
            unreachable!()
        };
        let payload = if v3 {
            OrderPayload::new_v3(payload.order.clone(), payload.expiration)
        } else {
            signed.payload.clone()
        };
        let config = polymarket_client_sdk_v2::contract_config(POLYGON, neg_risk).unwrap();
        let hash =
            expected_order_id(&payload, &ExchangeAddresses::from_config(config), POLYGON).unwrap();
        PreparedOrderEnvelope {
            token_id: "900001".into(),
            side: "BUY".into(),
            price: "0.5".into(),
            size: "10".into(),
            buy_budget_usdc: Some("5".into()),
            buy_shares_exact: true,
            salt: 42,
            order_type: "GTD".into(),
            expires_at: chrono::DateTime::from_timestamp(expires as i64, 0)
                .map(|value| value.to_rfc3339()),
            post_only: true,
            expected_taker_order_id: format!("{hash:#x}"),
            signed_order_json: raw.to_string(),
        }
    }

    #[test]
    fn the_matching_domain_names_the_settling_exchange() {
        for neg_risk in [false, true] {
            let config = polymarket_client_sdk_v2::contract_config(POLYGON, neg_risk).unwrap();
            assert_eq!(
                verify_v2_identity(&envelope(neg_risk, false), FUNDER, neg_risk).unwrap(),
                format!("{:#x}", config.exchange_v2.unwrap())
            );
            assert_eq!(
                verify_v2_identity(&envelope(neg_risk, true), FUNDER, neg_risk).unwrap(),
                EXCHANGE_V3
            );
        }
    }

    #[test]
    fn an_order_id_from_neither_domain_is_refused() {
        let mut changed = envelope(false, true);
        changed.expected_taker_order_id = format!("0x{}", "9".repeat(64));
        assert!(verify_v2_identity(&changed, FUNDER, false).is_err());
        // A V2 order verified against the other neg-risk config does not match.
        assert!(verify_v2_identity(&envelope(true, false), FUNDER, false).is_err());
    }
}
