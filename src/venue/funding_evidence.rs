//! Read-only cash evidence. A balance is usable only at the same verified
//! canonical finalized anchor as each retired order's settlement.
use rust_decimal::Decimal;

/// OrderFilled V2 amounts: (shares, principal, fee, signed holder cash delta).
fn decode_cash(_data: &str) -> Result<(Decimal,Decimal,Decimal,Decimal),String> {
    todo!("V2 cash settlement decoder")
}

#[cfg(test)]
mod tests {
    use super::*;
    fn data(side:u64,maker:u64,taker:u64,fee:u64)->String {
        format!("0x{side:064x}{:064x}{maker:064x}{taker:064x}{fee:064x}{:064x}{:064x}",900001,0,0)
    }
    #[test]
    fn buy_cash_includes_fee_once_and_sell_cash_is_net_of_fee() {
        let buy=decode_cash(&data(0,28_000_000,56_000_000,250_000)).unwrap();
        assert_eq!(buy,(Decimal::from(56),Decimal::from(28),Decimal::new(25,2),Decimal::new(-2825,2)));
        let sell=decode_cash(&data(1,2_000_000,860_000,34_310)).unwrap();
        assert_eq!(sell,(Decimal::from(2),Decimal::new(86,2),Decimal::new(3431,5),Decimal::new(82569,5)));
    }
    #[test]
    fn malformed_or_negative_net_settlement_is_never_zero_cash() {
        for malformed in ["0x".into(),data(3,1,1,0),data(1,1,10,11),data(0,0,10,0),format!("0x{}","f".repeat(448))] {
            assert!(decode_cash(&malformed).is_err());
        }
    }
}
