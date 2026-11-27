use super::*;

/// A fresh-book best ask for the single FAK retry after a deterministic
/// no-match.  This is deliberately one displayed level, never a depth sweep:
/// the retry may take only immediately available liquidity at the best ask.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct NoFakSweepQuote {
    pub limit_price: Decimal,
    pub visible_shares: Decimal,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct GtdMarketSpec {
    pub expires_at: DateTime<Utc>,
    pub tick_size: Decimal,
    pub minimum_order_size: Decimal,
    /// Sports kickoff from the venue market; `None` for non-game markets.
    pub game_start_time: Option<DateTime<Utc>>,
}

/// Venue lifetime that must remain between a pre-game GTD's expiry and kickoff.
pub const GAME_START_MARGIN: chrono::Duration = chrono::Duration::seconds(30);

/// Sports markets cancel every resting order at game start, after which the
/// order-by-ID lookup can stop serving it and the zero fill becomes unprovable
/// without chain evidence. A pre-game GTD therefore expires before kickoff;
/// orders placed after kickoff are not cancelled and keep the policy expiry.
/// The venue expires a GTD 60 seconds before its signed timestamp.
pub fn cap_before_game_start(
    mut spec: GtdMarketSpec,
    now: DateTime<Utc>,
) -> Result<GtdMarketSpec, String> {
    let Some(start) = spec.game_start_time else {
        return Ok(spec);
    };
    if start <= now {
        return Ok(spec);
    }
    let latest = start - GAME_START_MARGIN + chrono::Duration::seconds(60);
    if spec.expires_at <= latest {
        return Ok(spec);
    }
    if latest < now + GTD_MAKER_EXPIRY {
        return Err("game starts too soon for a pre-game GTD order".to_owned());
    }
    spec.expires_at = latest;
    Ok(spec)
}

/// Bounded resting lifetime for the post-only GTD maker retry. Deliberately
/// unrelated to `MarketResponse.end_date_iso`: that field is a day-level
/// placeholder for auto-generated recurring crypto slots, not the real
/// per-window resolution instant, so anchoring a maker order's expiry to it
/// leaves resting orders open far longer than intended (and, in some
/// genuinely-still-open markets, rejects the order outright). The value is
/// pinned above the venue's hard floor of 180 seconds (Polymarket rejects
/// GTD expirations closer than that with `"expiration is less than 180
/// seconds in the future"`), with a small margin to absorb clock skew and
/// the time between computing `expires_at` here and the venue receiving the
/// signed request. It remains short relative to a market's actual lifetime
/// (these are 5/15-minute crypto slots), so the original design goal --
/// bounded resting exposure, decoupled from the unreliable `end_date_iso`
/// field -- is unaffected.
pub const GTD_MAKER_EXPIRY: chrono::Duration = chrono::Duration::seconds(200);

/// Validates a freshly-fetched `MarketResponse` and derives the bounded GTD
/// maker spec used by the post-only retry. Pure: takes `now` explicitly so
/// callers (and tests) can pin the expected `expires_at`. The "is this
/// market still open?" question is answered by `closed`/`accepting_orders`,
/// not by `end_date_iso`, because the latter is not a reliable per-window
/// timestamp on Polymarket's recurring crypto slots.
pub fn derive_gtd_market_spec(
    market: &polymarket_client_sdk_v2::clob::types::response::MarketResponse,
    now: DateTime<Utc>,
) -> Result<GtdMarketSpec, String> {
    if market.closed || !market.accepting_orders {
        return Err(
            "market is closed or not accepting orders; refusing GTD maker order".to_owned(),
        );
    }
    if market.minimum_tick_size <= Decimal::ZERO {
        return Err("market end lookup returned invalid minimum_tick_size".to_owned());
    }
    if market.minimum_order_size <= Decimal::ZERO {
        return Err("market lookup returned invalid minimum_order_size".to_owned());
    }
    Ok(GtdMarketSpec {
        expires_at: now + GTD_MAKER_EXPIRY,
        tick_size: market.minimum_tick_size,
        minimum_order_size: market.minimum_order_size,
        game_start_time: market.game_start_time,
    })
}

/// Returns the lowest-displayed ask price from a fresh book, ignoring the
/// advertised size at that level. The maker-only execution path caps a
/// post-only GTD BUY at this value (when it is more favorable than the
/// leader-derived ceiling) so the resting order never crosses an existing
/// ask on arrival. Unlike `no_fak_sweep_quote`, this helper does NOT
/// validate against a target share count: the maker-only path is shares-
/// pinned by `SizeRatio` *or* `max_order_shares`, and the price is the
/// only thing the live book informs. Empty book returns `Ok(None)` so the
/// caller (orchestrate) can fail closed with a distinct message rather
/// than parsing a "no asks" error string.
pub fn best_ask_price<I>(asks: I) -> Result<Option<Decimal>, String>
where
    I: IntoIterator<Item = (Decimal, Decimal)>,
{
    let mut levels: Vec<_> = asks.into_iter().collect();
    levels.sort_by_key(|(price, _)| *price);
    let Some((price, size)) = levels.into_iter().next() else {
        return Ok(None);
    };
    if price <= Decimal::ZERO || price >= Decimal::ONE || size <= Decimal::ZERO {
        return Err("fresh order book contains an invalid best ask level".to_owned());
    }
    Ok(Some(price))
}

/// Returns the best valid displayed ask from a fresh book. `target_shares` is
/// retained as a mandatory positive guard for the fixed-share retry contract;
/// it must not influence the price ceiling, otherwise a thin book turns a
/// retry into an unbounded multi-level sweep.
pub fn no_fak_sweep_quote<I>(
    asks: I,
    target_shares: Decimal,
) -> Result<NoFakSweepQuote, String>
where
    I: IntoIterator<Item = (Decimal, Decimal)>,
{
    if target_shares <= Decimal::ZERO {
        return Err("fixed-share no-FAK retry has a non-positive target".to_owned());
    }

    let mut levels: Vec<_> = asks.into_iter().collect();
    levels.sort_by_key(|(price, _)| *price);
    let Some((price, size)) = levels.into_iter().next() else {
        return Err("fresh order book has no asks".to_owned());
    };
    if price <= Decimal::ZERO || price >= Decimal::ONE || size <= Decimal::ZERO {
        return Err("fresh order book contains an invalid ask level".to_owned());
    }
    Ok(NoFakSweepQuote {
        limit_price: price,
        visible_shares: size,
    })
}
