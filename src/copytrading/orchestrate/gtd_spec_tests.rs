use super::*;

// --- GTD maker spec derivation ----------------------------------------------
//
// These pin the post-only GTD retry's market validation against
// `MarketResponse`. The bug they guard against (see
// `docs/gtd-market-end-lookup-bug.md`) is treating `end_date_iso` as this
// market slot's real resolution time: on auto-generated recurring crypto
// slots it is a day-level placeholder, so anchoring a maker expiry to it
// rejects genuinely-open markets and lengthens resting exposure on
// soon-to-resolve ones. The four cases below mirror the live venue samples
// cited in the bug report.

#[test]
fn derive_gtd_spec_accepts_an_open_market_with_a_stale_end_date_iso() {
    // Real-world shape from row 4 of the bug report: still tradeable on the
    // venue (closed=false, accepting_orders=true), yet end_date_iso is the
    // midnight-UTC placeholder that has already passed. The current code
    // rejected this; the fixed code must accept it and bound the expiry
    // independently of that field.
    let now = "2026-09-21T07:07:00Z".parse::<DateTime<Utc>>().unwrap();
    let market = gtd_market_fixture(
        false,
        true,
        Decimal::new(1, 2),
        Some("2026-09-21T00:00:00Z".parse::<DateTime<Utc>>().unwrap()),
    );

    let spec = derive_gtd_market_spec(&market, now).expect("open market must be accepted");

    assert_eq!(
        spec.expires_at,
        now + GTD_MAKER_EXPIRY,
        "expires_at must come from `now + GTD_MAKER_EXPIRY`, not end_date_iso",
    );
    assert_eq!(spec.tick_size, Decimal::new(1, 2));
}

#[test]
fn derive_gtd_spec_rejects_a_closed_market_regardless_of_end_date_iso() {
    let now = "2026-09-21T07:07:00Z".parse::<DateTime<Utc>>().unwrap();
    let market = gtd_market_fixture(
        true, // closed
        true,
        Decimal::new(1, 2),
        Some("2099-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap()),
    );

    let error = derive_gtd_market_spec(&market, now)
        .expect_err("a closed market must be refused even with a future end_date_iso");
    assert!(
        error.contains("closed or not accepting orders"),
        "rejection must identify the open-state failure: {error}",
    );
}

#[test]
fn derive_gtd_spec_rejects_a_market_that_is_not_accepting_orders() {
    let now = "2026-09-21T07:07:00Z".parse::<DateTime<Utc>>().unwrap();
    let market = gtd_market_fixture(
        false, // not closed...
        false, // ...but venue has paused accepting orders
        Decimal::new(1, 2),
        Some("2099-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap()),
    );

    let error = derive_gtd_market_spec(&market, now)
        .expect_err("a market with accepting_orders=false must be refused");
    assert!(
        error.contains("closed or not accepting orders"),
        "rejection must identify the open-state failure: {error}",
    );
}

#[test]
fn derive_gtd_spec_never_sources_expires_at_from_end_date_iso() {
    // Public contract: regardless of what the wire sends for `end_date_iso`,
    // a successfully-derived spec must have its `expires_at` pinned to
    // `now + GTD_MAKER_EXPIRY`. Any caller passing a None-equivalent or a
    // far-past value still observes a bounded, near-future expiry. This is
    // the behavioural promise that decouples GTD correctness from the API
    // field the bug report identifies as unreliable for recurring crypto
    // slots.
    let now = "2026-09-21T07:07:00Z".parse::<DateTime<Utc>>().unwrap();
    let cases = [
        // Already-passed placeholder, like the row-4 market in the bug
        // report (closed=false but end_date_iso = midnight UTC that has
        // already gone by).
        Some("2026-09-21T00:00:00Z".parse::<DateTime<Utc>>().unwrap()),
        // Far-future placeholder; would otherwise pin a maker order open
        // for the entire slot lifetime.
        Some("2099-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap()),
    ];

    for end_date_iso in cases {
        let market =
            gtd_market_fixture(false, true, Decimal::new(1, 2), end_date_iso);
        let spec = derive_gtd_market_spec(&market, now).expect("open market must be accepted");
        assert_eq!(
            spec.expires_at,
            now + GTD_MAKER_EXPIRY,
            "expires_at must come from `now + GTD_MAKER_EXPIRY`, not end_date_iso={end_date_iso:?}",
        );
    }
}

#[test]
fn derive_gtd_spec_still_rejects_a_market_with_a_non_positive_tick_size() {
    // Preserved invariant: a malformed `minimum_tick_size` is still a
    // refusal, independent of the open-state check.
    let now = "2026-09-21T07:07:00Z".parse::<DateTime<Utc>>().unwrap();
    let market = gtd_market_fixture(
        false,
        true,
        Decimal::ZERO,
        Some("2099-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap()),
    );

    let error = derive_gtd_market_spec(&market, now)
        .expect_err("a zero tick_size must be refused");
    assert!(
        error.contains("invalid minimum_tick_size"),
        "rejection must identify the tick-size failure: {error}",
    );
}

#[test]
fn gtd_maker_expiry_constant_is_above_the_venue_floor_and_short_relative_to_slot_life() {
    // The venue rejects GTD expirations closer than 180 seconds in the
    // future with "expiration is less than 180 seconds in the future"
    // (post-deploy incident on intent 536, 2026-09-21 -- see
    // `docs/gtd-maker-expiry-too-short.md`). Pin that floor plus a small
    // safety margin so this specific regression can't recur silently.
    // Also pin the upper bound so the constant stays short relative to a
    // market's actual lifetime (5/15-minute crypto slots), which is the
    // original design goal of decoupling `expires_at` from
    // `MarketResponse.end_date_iso`.
    assert!(
        GTD_MAKER_EXPIRY >= chrono::Duration::seconds(180),
        "GTD maker resting lifetime must meet the venue's 180s minimum; \
         a shorter value is rejected pre-book with \"expiration is less \
         than 180 seconds in the future\"",
    );
    assert!(
        GTD_MAKER_EXPIRY <= chrono::Duration::minutes(5),
        "GTD maker resting lifetime must stay short relative to a slot's \
         lifetime; a longer value regresses the bounded-exposure design \
         that the original bug fix introduced",
    );
}
