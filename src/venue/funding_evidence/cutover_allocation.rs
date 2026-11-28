//! Cash classification, not baseline installation. The caller must capture a
//! complete inventory and verify the balance separately before adopting it.
use super::*;

pub struct CutoverOrder {
    pub attempt_id: i64,
    pub envelope: PreparedOrderEnvelope,
    /// A separately established fee ceiling, not an assumed zero for old FAKs.
    /// Missing bounds keep the allocation incomplete. Never admission authority.
    pub maximum_fee: Option<Decimal>,
}
#[derive(Debug, PartialEq, Eq, Serialize)]
pub enum CutoverTreatment {
    Included,
    Retained,
    FeeBoundMissing,
    PendingSell,
    Alias,
}
#[derive(Debug, Serialize)]
pub struct CutoverOrderAllocation {
    pub attempt_id: i64,
    pub owner_attempt_id: i64,
    pub treatment: CutoverTreatment,
    pub retained_cash: Option<Decimal>,
}
#[derive(Debug, Serialize)]
pub struct CutoverCashAllocation {
    pub included_buy_cash: Decimal,
    pub retained: Decimal,
    pub available: Option<Decimal>,
    pub orders: Vec<CutoverOrderAllocation>,
}
/// Account arithmetic only: this result cannot be applied to the funding ledger.
/// In particular, supplied cash and fee bounds are not verified by this function.
pub fn allocate_cutover_cash(
    binding: &FundingBinding,
    anchor: &Anchor,
    cash: Decimal,
    orders: &[CutoverOrder],
    proofs: &[VerifiedClosedOrderCash],
) -> Result<CutoverCashAllocation, String> {
    if cash < Decimal::ZERO || cash.normalize().scale() > 6 {
        return Err("invalid cutover cash".into());
    }
    let mut by_hash = BTreeMap::new();
    for proof in proofs {
        if proof.binding() != binding || proof.anchor() != anchor {
            return Err("cutover proof binding/anchor differs".into());
        }
        let key = proof
            .envelope()
            .expected_taker_order_id
            .to_ascii_lowercase();
        if by_hash.insert(key, proof).is_some() {
            return Err("duplicate cutover proof".into());
        }
    }
    let mut ids = BTreeSet::new();
    let mut canonical: BTreeMap<String, &CutoverOrder> = BTreeMap::new();
    let mut rows = Vec::new();
    let mut retained = Decimal::ZERO;
    let mut included = Decimal::ZERO;
    let mut complete = true;
    let mut ordered: Vec<_> = orders.iter().collect();
    ordered.sort_by_key(|o| o.attempt_id);
    for order in ordered {
        if order.attempt_id <= 0 || !ids.insert(order.attempt_id) {
            return Err("invalid or duplicate cutover attempt".into());
        }
        let signed = verify_envelope_binding(&order.envelope, binding)?;
        if order.maximum_fee.is_some_and(|fee| fee < Decimal::ZERO) {
            return Err("negative cutover fee bound".into());
        }
        let key = order.envelope.expected_taker_order_id.to_ascii_lowercase();
        if let Some(prior) = canonical.get(&key) {
            if prior.envelope != order.envelope || prior.maximum_fee != order.maximum_fee {
                return Err("conflicting signed order aliases".into());
            }
            rows.push(CutoverOrderAllocation {
                attempt_id: order.attempt_id,
                owner_attempt_id: prior.attempt_id,
                treatment: CutoverTreatment::Alias,
                retained_cash: Some(Decimal::ZERO),
            });
            continue;
        }
        canonical.insert(key.clone(), order);
        let (treatment, hold) = if let Some(proof) = by_hash.remove(&key) {
            if proof.envelope() != &order.envelope {
                return Err("cutover proof envelope differs".into());
            }
            if order.envelope.side == "BUY" {
                included = included
                    .checked_add(-proof.cash_delta())
                    .ok_or("included cash overflow")?;
            }
            (CutoverTreatment::Included, Some(Decimal::ZERO))
        } else if order.envelope.side == "SELL" {
            // Unsettled proceeds never increase opening cash.
            (CutoverTreatment::PendingSell, Some(Decimal::ZERO))
        } else if let Some(fee) = order.maximum_fee {
            let fee =
                fee.round_dp_with_strategy(6, rust_decimal::RoundingStrategy::ToPositiveInfinity);
            let hold = signed
                .principal
                .checked_add(fee)
                .ok_or("cutover hold overflow")?;
            retained = retained.checked_add(hold).ok_or("cutover total overflow")?;
            (CutoverTreatment::Retained, Some(hold))
        } else {
            complete = false;
            (CutoverTreatment::FeeBoundMissing, None)
        };
        rows.push(CutoverOrderAllocation {
            attempt_id: order.attempt_id,
            owner_attempt_id: order.attempt_id,
            treatment,
            retained_cash: hold,
        });
    }
    if !by_hash.is_empty() {
        return Err("cutover proof is outside inventory".into());
    }
    Ok(CutoverCashAllocation {
        included_buy_cash: included,
        retained,
        available: if complete {
            Some(
                cash.checked_sub(retained)
                    .ok_or("cutover subtraction overflow")?
                    .max(Decimal::ZERO),
            )
        } else {
            None
        },
        orders: rows,
    })
}
