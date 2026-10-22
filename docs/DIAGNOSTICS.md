# Venue diagnostics

Use GHOST to compare strict venue balances against a timestamped snapshot; use
canary to investigate envelope construction, submission and lookup behavior.
Commands contact the venue and run on the execution host described in
[server deployment](SERVER_DEPLOYMENT.md). Real-order canaries follow the
owner-authorization boundary in [AGENTS](../AGENTS.md). Evidence applies to the
recorded construction version and observation window.

## Authenticated GHOST verification

`ghost_verify` performs only authenticated balance reads; it has no order,
cancel, approval, deposit, or credential-creation path. By default it uses the
signing key to derive an **existing** CLOB L2 credential; a failed derivation
does not create one. It needs a timestamped manual snapshot and these local
process-environment variables, never a committed file:

```text
POLYCOPY_CLOB_PRIVATE_KEY=[signing key]
POLYCOPY_CLOB_SIGNATURE_TYPE=eoa|proxy|gnosis_safe|poly1271
POLYCOPY_CLOB_FUNDER=[optional for proxy/gnosis_safe; required for poly1271]
POLYCOPY_GHOST_SNAPSHOT_AT_UTC=[snapshot timestamp in UTC]
POLYCOPY_GHOST_EXPECTED_COLLATERAL=[decimal]
POLYCOPY_GHOST_EXPECTED_TOKEN_BALANCES=123456789=1.5,987654321=0
```

If the existing API credential was created with a non-default nonce, set
`POLYCOPY_CLOB_L2_NONCE=[u32]`. Alternatively, provide all three existing L2
credential variables (`POLYCOPY_CLOB_L2_API_KEY`,
`POLYCOPY_CLOB_L2_API_SECRET`, and `POLYCOPY_CLOB_L2_API_PASSPHRASE`) to skip
derivation. Partial credentials are rejected, and a nonce cannot be combined
with supplied credentials.

The derive-only request uses the signing EOA and optional nonce. `funder` and
`signature_type` configure the subsequently authenticated CLOB client; they do
not cause a different L2 credential to be created or selected.

For Proxy or Gnosis Safe wallets, explicitly set `POLYCOPY_CLOB_FUNDER` to the
funded address shown in Polymarket before GHOST verification. The current SDK
can derive a proxy/Safe address from the signing EOA, but the real balance check
must prove it selects the intended funded account. `poly1271` requires an
explicit funder; use GHOST and canary diagnostics to validate venue behavior
for a configured wallet mode before relying on it.

Then run `cargo run --locked --features intl_clob --bin ghost_verify`. The
command prints only redacted per-row status, returns exit code `3` for a
mismatch or query failure, and never treats a clean result as trading approval.
Record the result using
[`docs/PHASE_0_GHOST_REPORT.md`](PHASE_0_GHOST_REPORT.md).

## Canary probe (dry run by default)

`canary_probe` builds and signs one FAK order and, by default, stops there —
it never calls the venue's order-writing endpoint unless the operator
explicitly sets `POLYCOPY_CANARY_CONFIRM_SUBMIT=yes` in their own shell. A dry run still
authenticates, builds, and signs the order twice against the live venue. It
checks construction and signature equality for that envelope; submission, fills
and recovery require their own observations.

It reuses the same `POLYCOPY_CLOB_*` credential variables as `ghost_verify`,
plus:

```text
POLYCOPY_CANARY_LABEL=[short stable label, used under canary-artifacts/<label>/]
POLYCOPY_CANARY_TOKEN_ID=[decimal outcome token ID]
POLYCOPY_CANARY_SIDE=BUY|SELL
POLYCOPY_CANARY_PRICE=[decimal, strictly between 0 and 1]
POLYCOPY_CANARY_SIZE=[decimal, positive]
POLYCOPY_CANARY_CONFIRM_SUBMIT=yes      # only this exact value submits the first order
POLYCOPY_CANARY_CONFIRM_DUPLICATE=yes   # only this exact value also submits a second, independently-signed copy
```

For the default USDC-budget BUY form, `POLYCOPY_CANARY_SIZE` is the maximum maker-side USDC budget and
must have at most two decimal places; the probe constructs a marketable FAK
at `POLYCOPY_CANARY_PRICE`. For a SELL, it remains the outcome-token share
quantity. Choose `POLYCOPY_CANARY_PRICE` away from the current market and
the smallest permitted `POLYCOPY_CANARY_SIZE`: the order is always
Fill-And-Kill (this project has no cancel-order client, so a resting GTC
canary could be filled later with nothing able to close it), and submitting a canary may create a real fill. Use the approved size and
record the result; a chosen price is not a guarantee of no execution.

Run `cargo run --locked --features intl_clob --bin canary_probe`. Every
persisted record lands under the gitignored `canary-artifacts/<label>/`
directory (spec, submission, and lookup records only — never a private key,
full envelope, or raw response body). Each new `spec.json` records the build
Git commit and a construction-contract fingerprint; a canary result is valid
only for that recorded construction version. Record the redacted result using
[`docs/PHASE_0_5_CANARY_REPORT.md`](PHASE_0_5_CANARY_REPORT.md).

The separate share-capped BUY experiment and its restrictions are described in
[the canary report](PHASE_0_5_CANARY_REPORT.md). Use the report's procedure for
that form rather than applying the default USDC-budget sizing instructions.

For a timed sequence of GHOST observations and drift analysis, see
[verification tooling](PHASE_7_VERIFICATION.md#optional-12-hour-ghost-run).
