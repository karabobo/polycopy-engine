//! Orchestration for the Phase 0.5 CLOB submission-safety canary.
//!
//! This is the only place in the project that calls an order-writing venue
//! method. It exists solely to answer the three Phase 0.5 questions in
//! `docs/COPY_ENGINE_BLUEPRINT.md` with one deliberately tiny, FAK-only
//! order; it is not a reusable trading API and nothing else in this crate
//! depends on it. `src/bin/canary_probe.rs` is a dry run unless the operator
//! explicitly opts in via environment variables — see that file's doc
//! comment for the exact gate.
//!
//! Credential handling mirrors the retired GHOST verifier (same environment
//! variable names, same derive-only-by-default policy, same "never `Debug`, never
//! logged" discipline for secrets) but is kept as a separate copy rather than
//! a shared refactor, so this new, higher-risk code path cannot regress the
//! already-verified Phase 0 GHOST tool.

use std::{collections::HashMap, env, error::Error, fmt, fs, path::PathBuf, str::FromStr};

use polymarket_client_sdk_v2::{
    auth::{state::Authenticated, Credentials, LocalSigner, Normal, Signer},
    clob::{
        types::{
            response::{OpenOrderResponse, PostOrderResponse},
            Amount, OrderPayload, OrderType, Side, SignableOrder, SignatureType, SignedOrder,
        },
        Client, Config,
    },
    contract_config,
    error::Error as SdkError,
    types::{Address, Decimal, B256, U256},
    POLYGON,
};

use crate::canary::{CanaryOrderSpec, CanarySide};
use crate::venue::{
    execution_contract::ClobOrderAmount,
    order_hash::{self, ExchangeAddresses, OrderHashError},
};

type AuthenticatedClient = Client<Authenticated<Normal>>;

const CLOB_HOST: &str = "https://clob.polymarket.com";

const PRIVATE_KEY_ENV: &str = "POLYCOPY_CLOB_PRIVATE_KEY";
const API_KEY_ENV: &str = "POLYCOPY_CLOB_L2_API_KEY";
const API_SECRET_ENV: &str = "POLYCOPY_CLOB_L2_API_SECRET";
const API_PASSPHRASE_ENV: &str = "POLYCOPY_CLOB_L2_API_PASSPHRASE";
const API_NONCE_ENV: &str = "POLYCOPY_CLOB_L2_NONCE";
const SIGNATURE_TYPE_ENV: &str = "POLYCOPY_CLOB_SIGNATURE_TYPE";
const FUNDER_ENV: &str = "POLYCOPY_CLOB_FUNDER";

const TOKEN_ID_ENV: &str = "POLYCOPY_CANARY_TOKEN_ID";
const SIDE_ENV: &str = "POLYCOPY_CANARY_SIDE";
const PRICE_ENV: &str = "POLYCOPY_CANARY_PRICE";
const SIZE_ENV: &str = "POLYCOPY_CANARY_SIZE";
const LABEL_ENV: &str = "POLYCOPY_CANARY_LABEL";
const SYSTEMD_CREDENTIALS_DIRECTORY_ENV: &str = "CREDENTIALS_DIRECTORY";
const SYSTEMD_SECRET_CREDENTIAL_NAME: &str = "polycopy-canary-secrets";

/// Set to exactly `yes` to allow the one live `post_order` call. Any other
/// value, including unset, keeps the probe a dry run.
pub const CONFIRM_SUBMIT_ENV: &str = "POLYCOPY_CANARY_CONFIRM_SUBMIT";
/// Set to exactly `yes` (in addition to [`CONFIRM_SUBMIT_ENV`]) to also submit
/// a second, independently-signed copy of the same order for the
/// byte-identical duplicate-submission question. Only meaningful once the
/// first submission's result already exists on disk.
pub const CONFIRM_DUPLICATE_ENV: &str = "POLYCOPY_CANARY_CONFIRM_DUPLICATE";
/// BUY form selector for the canary. `usdc` (default) submits a
/// USDC-budget FAK BUY; `shares` submits a share-denominated FAK BUY at
/// `POLYCOPY_CANARY_PRICE` and treats `POLYCOPY_CANARY_SIZE` as a share
/// count. Other values are rejected.
pub const BUY_FORM_ENV: &str = "POLYCOPY_CANARY_BUY_FORM";
/// Hard ceiling on the worst-case canary spend. Five USDC, unconfigurable.
pub const MAX_CANARY_SPEND_USDC_STR: &str = "5";
/// Hard ceiling on the worst-case canary spend, evaluated at call time
/// because Decimal parsing is not const-eval-compatible on the current
/// rust_decimal release. The numeric value is fixed by
/// [`MAX_CANARY_SPEND_USDC_STR`] and must never be raised.
pub fn max_canary_spend_usdc() -> Decimal {
    Decimal::from_str(MAX_CANARY_SPEND_USDC_STR).expect("5 is a valid Decimal literal")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CanaryBuyForm {
    Usdc,
    Shares,
}

impl CanaryBuyForm {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Usdc => "usdc",
            Self::Shares => "shares",
        }
    }
}

impl std::str::FromStr for CanaryBuyForm {
    type Err = CanaryRunConfigError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "usdc" => Ok(Self::Usdc),
            "shares" => Ok(Self::Shares),
            _ => Err(CanaryRunConfigError::InvalidBuyForm),
        }
    }
}

pub struct CanaryRunConfig {
    private_key: String,
    credential_source: CredentialSource,
    signature_type: ClobSignatureType,
    funder: Option<Address>,
    pub spec: CanaryOrderSpec,
    pub label: String,
    pub buy_form: CanaryBuyForm,
}

impl CanaryRunConfig {
    pub fn from_env() -> Result<Self, CanaryRunConfigError> {
        let systemd_secrets = load_systemd_secret_credential()?;
        Self::from_lookup(|name| match &systemd_secrets {
            // A systemd invocation has an explicit credential directory. In
            // that mode signing/L2 material is accepted only from the
            // credential file, never from the process environment.
            Some(secrets) if secret_environment_name(name).is_some() => secrets.get(name).cloned(),
            _ => env::var(name).ok(),
        })
    }

    fn from_lookup<F>(lookup: F) -> Result<Self, CanaryRunConfigError>
    where
        F: Fn(&str) -> Option<String>,
    {
        let private_key = required(&lookup, PRIVATE_KEY_ENV)?;
        let credential_source = credential_source(&lookup)?;

        let signature_type = match lookup(SIGNATURE_TYPE_ENV) {
            Some(raw) if !raw.trim().is_empty() => ClobSignatureType::from_str(&raw)?,
            _ => ClobSignatureType::Eoa,
        };

        let funder = match lookup(FUNDER_ENV) {
            Some(raw) if !raw.trim().is_empty() => Some(
                Address::from_str(raw.trim())
                    .map_err(|_| CanaryRunConfigError::InvalidFunderAddress)?,
            ),
            _ => None,
        };
        signature_type.validate_funder(funder)?;

        let token_id = required(&lookup, TOKEN_ID_ENV)?;
        let side = required(&lookup, SIDE_ENV)?
            .parse::<CanarySide>()
            .map_err(|_| CanaryRunConfigError::InvalidSide)?;
        let price = parse_decimal(&required(&lookup, PRICE_ENV)?, PRICE_ENV)?;
        let size = parse_decimal(&required(&lookup, SIZE_ENV)?, SIZE_ENV)?;
        let spec = CanaryOrderSpec::new(token_id, side, price, size)
            .map_err(CanaryRunConfigError::Spec)?;
        let buy_form = match lookup(BUY_FORM_ENV) {
            Some(raw) if !raw.trim().is_empty() => raw.parse::<CanaryBuyForm>()?,
            _ => CanaryBuyForm::Usdc,
        };
        if side == CanarySide::Buy {
            validate_buy_form_size(&spec, buy_form)?;
        }
        let label = required(&lookup, LABEL_ENV)?;

        Ok(Self {
            private_key,
            credential_source,
            signature_type,
            funder,
            spec,
            label,
            buy_form,
        })
    }

    /// Confirms this run is authorized to submit the first live order.
    pub fn confirm_submit(&self) -> bool {
        std::env::var(CONFIRM_SUBMIT_ENV).as_deref() == Ok("yes")
    }

    /// Confirms this run is additionally authorized to submit the duplicate.
    pub fn confirm_duplicate(&self) -> bool {
        std::env::var(CONFIRM_DUPLICATE_ENV).as_deref() == Ok("yes")
    }

    /// The canary's form, fixed at `usdc` for SELL orders regardless of
    /// `POLYCOPY_CANARY_BUY_FORM`; share form only applies to BUYs.
    pub fn effective_buy_form(&self) -> CanaryBuyForm {
        if self.spec.side() == CanarySide::Sell { CanaryBuyForm::Usdc } else { self.buy_form }
    }

    /// Worst-case spend the canary will sign for, in USDC. The hard ceiling
    /// is `max_canary_spend_usdc()` regardless of which form is in use.
    pub fn worst_case_spend(&self) -> Result<Decimal, CanaryRunConfigError> {
        match self.effective_buy_form() {
            CanaryBuyForm::Usdc => {
                if self.spec.side() == CanarySide::Buy {
                    self.spec.buy_maker_budget().map_err(CanaryRunConfigError::Spec)
                } else {
                    // SELL spends zero USDC: it only consumes an existing
                    // account position.
                    Ok(Decimal::ZERO)
                }
            }
            CanaryBuyForm::Shares => Ok(self.spec.size() * self.spec.price()),
        }
    }

    /// Builds an authenticated CLOB client using supplied credentials or a
    /// strict derive-only L2 request. Never calls API-key creation.
    pub async fn authenticated_client(&self) -> Result<AuthenticatedClient, CanaryRunError> {
        let signer = LocalSigner::from_str(&self.private_key)
            .map_err(|_| CanaryRunError::InvalidPrivateKey)?
            .with_chain_id(Some(POLYGON));
        let unauthenticated = Client::new(CLOB_HOST, Config::default())
            .map_err(CanaryRunError::ClientInitialization)?;
        let credentials = match &self.credential_source {
            CredentialSource::Existing {
                api_key,
                api_secret,
                api_passphrase,
            } => {
                let api_key = api_key.parse().map_err(|_| CanaryRunError::InvalidApiKey)?;
                Credentials::new(api_key, api_secret.clone(), api_passphrase.clone())
            }
            CredentialSource::Derive { nonce } => unauthenticated
                .derive_api_key(&signer, *nonce)
                .await
                .map_err(CanaryRunError::CredentialDerivation)?,
        };
        let builder = unauthenticated
            .authentication_builder(&signer)
            .credentials(credentials)
            .signature_type(self.signature_type.as_sdk());
        let builder = match self.funder {
            Some(funder) => builder.funder(funder),
            None => builder,
        };
        builder
            .authenticate()
            .await
            .map_err(CanaryRunError::Authentication)
    }

    /// Builds the signer used both to authenticate and to sign orders.
    pub fn signer(&self) -> Result<impl Signer + Clone, CanaryRunError> {
        Ok(LocalSigner::from_str(&self.private_key)
            .map_err(|_| CanaryRunError::InvalidPrivateKey)?
            .with_chain_id(Some(POLYGON)))
    }
}

/// Builds the one `SignableOrder` for this attempt. Local field validation
/// plus one construction call against the authenticated client; no
/// order-writing call happens here (see the module doc for the exact
/// boundary).
pub async fn build_signable_order(
    client: &AuthenticatedClient,
    spec: &CanaryOrderSpec,
    buy_form: CanaryBuyForm,
) -> Result<SignableOrder, CanaryRunError> {
    let token_id =
        U256::from_str(spec.token_id()).map_err(|_| CanaryRunError::InvalidCanaryTokenId)?;
    let form = if spec.side() == CanarySide::Sell { CanaryBuyForm::Usdc } else { buy_form };
    match (form, spec.side()) {
        (CanaryBuyForm::Usdc, CanarySide::Buy) => {
            let budget = spec.buy_maker_budget().map_err(CanaryRunError::Spec)?;
            client
                .market_order()
                .token_id(token_id)
                .side(Side::Buy)
                .price(spec.price())
                .amount(Amount::usdc(budget).map_err(CanaryRunError::Building)?)
                .order_type(OrderType::FAK)
                .build()
                .await
                .map_err(CanaryRunError::Building)
        }
        (CanaryBuyForm::Shares, CanarySide::Buy) => {
            let shares = spec.size();
            // The production prepare path (see `src/copytrading/prepare.rs`,
            // `ClobOrderAmount::BuyTakerShares`) routes the share-denominated
            // FAK BUY through `market_order().amount(Amount::shares(...))`
            // with the limit price. Use the same builder path here.
            client
                .market_order()
                .token_id(token_id)
                .side(Side::Buy)
                .price(spec.price())
                .amount(Amount::shares(shares).map_err(CanaryRunError::Building)?)
                .order_type(OrderType::FAK)
                .build()
                .await
                .map_err(CanaryRunError::Building)
        }
        (_, CanarySide::Sell) => client
            .limit_order()
            .token_id(token_id)
            .side(Side::Sell)
            .price(spec.price())
            .size(spec.size())
            .order_type(OrderType::FAK)
            .build()
            .await
            .map_err(CanaryRunError::Building),
    }
}

/// Canary's independently-maintained construction contract. It deliberately
/// does not call production preparation; the all-features drift test compares
/// the two results before either path can reach an SDK builder.
pub fn construction_amount(
    spec: &CanaryOrderSpec,
    buy_form: CanaryBuyForm,
) -> Result<ClobOrderAmount, CanaryRunError> {
    let form = if spec.side() == CanarySide::Sell { CanaryBuyForm::Usdc } else { buy_form };
    match (form, spec.side()) {
        (CanaryBuyForm::Usdc, CanarySide::Buy) => spec
            .buy_maker_budget()
            .map(ClobOrderAmount::BuyMakerUsdc)
            .map_err(CanaryRunError::Spec),
        (CanaryBuyForm::Shares, CanarySide::Buy) => Ok(ClobOrderAmount::BuyTakerShares(spec.size())),
        (_, CanarySide::Sell) => Ok(ClobOrderAmount::SellMakerShares(spec.size())),
    }
}

/// Validates the BUY canary in the chosen form before any network call.
/// The shares form must carry a share count with at most two decimals; the
/// USDC form keeps the existing cent-denominated budget rule.
fn validate_buy_form_size(
    spec: &CanaryOrderSpec,
    buy_form: CanaryBuyForm,
) -> Result<(), CanaryRunConfigError> {
    match buy_form {
        CanaryBuyForm::Usdc => spec.buy_maker_budget().map(|_| ()).map_err(CanaryRunConfigError::Spec),
        CanaryBuyForm::Shares => {
            if spec.size().scale() > 2 {
                return Err(CanaryRunConfigError::BuySharePrecision { shares: spec.size() });
            }
            Ok(())
        }
    }
}

/// Signs `signable` twice from two independent clones. Both signatures are
/// expected to be byte-identical (EIP-712 signing over the same struct with
/// the same key is deterministic), which is what lets the duplicate-
/// submission question be tested without ever persisting a `SignedOrder`
/// across a process boundary (the SDK does not implement `Deserialize` for
/// it).
pub async fn sign_twice<S: Signer>(
    client: &AuthenticatedClient,
    signer: &S,
    signable: SignableOrder,
) -> Result<(SignedOrder, SignedOrder), CanaryRunError> {
    let first = client
        .sign(signer, signable.clone())
        .await
        .map_err(CanaryRunError::Signing)?;
    let second = client
        .sign(signer, signable)
        .await
        .map_err(CanaryRunError::Signing)?;
    Ok((first, second))
}

/// The one order-writing call in this project. Submits `order` exactly once;
/// callers must have already checked that no submission record exists yet
/// for this attempt (see `write_new_record` in `crate::canary`) before
/// calling this.
pub async fn submit(
    client: &AuthenticatedClient,
    order: SignedOrder,
) -> Result<PostOrderResponse, CanaryRunError> {
    client
        .post_order(order)
        .await
        .map_err(CanaryRunError::Submission)
}

/// Looks up a previously submitted order by its venue-assigned ID.
pub async fn lookup_by_id(
    client: &AuthenticatedClient,
    order_id: &str,
) -> Result<OpenOrderResponse, CanaryRunError> {
    client.order(order_id).await.map_err(CanaryRunError::Lookup)
}

/// Computes the order ID this project's own offline hash (see
/// `crate::venue::order_hash`) predicts for `payload`, by resolving the
/// token's neg-risk status and its matching exchange contract address. This
/// is a read-only call (one authenticated `neg_risk` GET) -- it never
/// writes anything to the venue, so it is safe to run on every dry run, not
/// only a confirmed live submission. Whether the result actually equals the
/// venue's real `order_id`/`taker_order_id` is exactly the open question
/// `docs/PHASE_0_5_CANARY_REPORT.md` still needs a live comparison to close.
pub async fn expected_order_id(
    client: &AuthenticatedClient,
    payload: &OrderPayload,
) -> Result<B256, CanaryRunError> {
    let token_id = match payload {
        OrderPayload::V1(p) => p.order.tokenId,
        OrderPayload::V2(p) => p.order.tokenId,
        _ => {
            return Err(CanaryRunError::OrderHash(
                OrderHashError::UnsupportedPayloadVersion,
            ))
        }
    };
    let neg_risk = client
        .neg_risk(token_id)
        .await
        .map_err(CanaryRunError::NegRiskQuery)?
        .neg_risk;
    let config = contract_config(POLYGON, neg_risk).ok_or(CanaryRunError::MissingContractConfig)?;
    let exchanges = ExchangeAddresses {
        v1: config.exchange,
        v2: config.exchange_v2,
    };

    order_hash::expected_order_id(payload, &exchanges, POLYGON).map_err(CanaryRunError::OrderHash)
}

enum CredentialSource {
    Existing {
        api_key: String,
        api_secret: String,
        api_passphrase: String,
    },
    Derive {
        nonce: Option<u32>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ClobSignatureType {
    Eoa,
    Proxy,
    GnosisSafe,
    Poly1271,
}

impl ClobSignatureType {
    fn as_sdk(self) -> SignatureType {
        match self {
            Self::Eoa => SignatureType::Eoa,
            Self::Proxy => SignatureType::Proxy,
            Self::GnosisSafe => SignatureType::GnosisSafe,
            Self::Poly1271 => SignatureType::Poly1271,
        }
    }

    fn validate_funder(self, funder: Option<Address>) -> Result<(), CanaryRunConfigError> {
        match (self, funder) {
            (Self::Eoa, Some(_)) => Err(CanaryRunConfigError::UnexpectedFunder),
            (Self::Poly1271, None) => Err(CanaryRunConfigError::MissingFunder),
            (Self::Poly1271, Some(address)) if address.is_zero() => {
                Err(CanaryRunConfigError::InvalidFunderAddress)
            }
            _ => Ok(()),
        }
    }
}

impl FromStr for ClobSignatureType {
    type Err = CanaryRunConfigError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "eoa" => Ok(Self::Eoa),
            "proxy" => Ok(Self::Proxy),
            "gnosis_safe" => Ok(Self::GnosisSafe),
            "poly1271" => Ok(Self::Poly1271),
            _ => Err(CanaryRunConfigError::InvalidSignatureType),
        }
    }
}

fn credential_source<F>(lookup: &F) -> Result<CredentialSource, CanaryRunConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    let api_key = optional(lookup, API_KEY_ENV);
    let api_secret = optional(lookup, API_SECRET_ENV);
    let api_passphrase = optional(lookup, API_PASSPHRASE_ENV);
    let supplied_count = [
        api_key.is_some(),
        api_secret.is_some(),
        api_passphrase.is_some(),
    ]
    .into_iter()
    .filter(|supplied| *supplied)
    .count();
    let nonce = optional(lookup, API_NONCE_ENV)
        .map(|raw| {
            raw.parse::<u32>()
                .map_err(|_| CanaryRunConfigError::InvalidL2Nonce)
        })
        .transpose()?;

    match supplied_count {
        0 => Ok(CredentialSource::Derive { nonce }),
        3 if nonce.is_none() => Ok(CredentialSource::Existing {
            api_key: api_key.expect("three supplied values include API key"),
            api_secret: api_secret.expect("three supplied values include API secret"),
            api_passphrase: api_passphrase.expect("three supplied values include API passphrase"),
        }),
        3 => Err(CanaryRunConfigError::NonceWithExistingCredentials),
        _ => Err(CanaryRunConfigError::IncompleteL2Credentials),
    }
}

fn required<F>(lookup: &F, name: &'static str) -> Result<String, CanaryRunConfigError>
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name)
        .filter(|value| !value.trim().is_empty())
        .ok_or(CanaryRunConfigError::MissingEnvironment { name })
}

fn optional<F>(lookup: &F, name: &str) -> Option<String>
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name).filter(|value| !value.trim().is_empty())
}

fn parse_decimal(raw: &str, name: &'static str) -> Result<Decimal, CanaryRunConfigError> {
    Decimal::from_str(raw.trim()).map_err(|_| CanaryRunConfigError::InvalidDecimal { name })
}

#[derive(Debug)]
pub enum CanaryRunConfigError {
    MissingEnvironment {
        name: &'static str,
    },
    EmptySystemdCredentialsDirectory,
    SystemdCredentialRead {
        path: PathBuf,
        source: std::io::Error,
    },
    InvalidSystemdCredentialEntry {
        line: usize,
    },
    UnexpectedSystemdCredentialName {
        line: usize,
        name: String,
    },
    DuplicateSystemdCredentialName {
        line: usize,
        name: &'static str,
    },
    InvalidFunderAddress,
    UnexpectedFunder,
    MissingFunder,
    InvalidSignatureType,
    InvalidDecimal {
        name: &'static str,
    },
    InvalidSide,
    IncompleteL2Credentials,
    InvalidL2Nonce,
    NonceWithExistingCredentials,
    Spec(crate::canary::CanarySpecError),
    InvalidBuyForm,
    BuySharePrecision { shares: Decimal },
    SpendExceedsCanaryCeiling { worst_case: Decimal },
    DuplicateRefusedForSharesForm,
}

impl fmt::Display for CanaryRunConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingEnvironment { name } => write!(formatter, "missing required {name}"),
            Self::EmptySystemdCredentialsDirectory => write!(
                formatter,
                "CREDENTIALS_DIRECTORY is set but empty; systemd secret credential cannot be read"
            ),
            Self::SystemdCredentialRead { path, source } => write!(
                formatter,
                "unable to read systemd secret credential at {}: {source}",
                path.display()
            ),
            Self::InvalidSystemdCredentialEntry { line } => write!(
                formatter,
                "systemd secret credential line {line} must use NAME=VALUE"
            ),
            Self::UnexpectedSystemdCredentialName { line, name } => write!(
                formatter,
                "systemd secret credential line {line} has unsupported name {name}"
            ),
            Self::DuplicateSystemdCredentialName { line, name } => write!(
                formatter,
                "systemd secret credential line {line} repeats {name}"
            ),
            Self::InvalidFunderAddress => write!(formatter, "invalid CLOB funder address"),
            Self::UnexpectedFunder => write!(formatter, "EOA mode must not set a funder"),
            Self::MissingFunder => write!(formatter, "Poly1271 mode requires a funder"),
            Self::InvalidSignatureType => write!(
                formatter,
                "CLOB signature type must be eoa, proxy, gnosis_safe, or poly1271"
            ),
            Self::InvalidDecimal { name } => write!(formatter, "invalid decimal value for {name}"),
            Self::InvalidSide => write!(formatter, "{SIDE_ENV} must be BUY or SELL"),
            Self::IncompleteL2Credentials => write!(
                formatter,
                "supply all three L2 credential variables or none to derive an existing credential"
            ),
            Self::InvalidL2Nonce => write!(formatter, "invalid L2 credential derivation nonce"),
            Self::NonceWithExistingCredentials => write!(
                formatter,
                "L2 credential nonce is only valid when deriving credentials"
            ),
            Self::Spec(source) => source.fmt(formatter),
            Self::InvalidBuyForm => write!(
                formatter,
                "{BUY_FORM_ENV} must be 'usdc' or 'shares'"
            ),
            Self::BuySharePrecision { shares } => write!(
                formatter,
                "BUY canary shares ({shares}) must have at most two decimals in shares form"
            ),
            Self::SpendExceedsCanaryCeiling { worst_case } => write!(
                formatter,
                "canary worst-case spend {worst_case} USDC exceeds the hard 5 USDC ceiling; refusing to sign"
            ),
            Self::DuplicateRefusedForSharesForm => write!(
                formatter,
                "{CONFIRM_DUPLICATE_ENV} is refused when {BUY_FORM_ENV}=shares: the share-capped FAK experiment runs a single submission only"
            ),
        }
    }
}

impl Error for CanaryRunConfigError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::SystemdCredentialRead { source, .. } => Some(source),
            Self::Spec(source) => Some(source),
            _ => None,
        }
    }
}

type SystemdSecretValues = HashMap<&'static str, String>;

/// Reads the one systemd credential file when launched by the static canary
/// unit. Returning `None` retains the explicit local CLI workflow.
fn load_systemd_secret_credential() -> Result<Option<SystemdSecretValues>, CanaryRunConfigError> {
    let Some(directory) = env::var_os(SYSTEMD_CREDENTIALS_DIRECTORY_ENV) else {
        return Ok(None);
    };
    if directory.is_empty() {
        return Err(CanaryRunConfigError::EmptySystemdCredentialsDirectory);
    }

    let path = PathBuf::from(directory).join(SYSTEMD_SECRET_CREDENTIAL_NAME);
    let contents = fs::read_to_string(&path).map_err(|source| {
        CanaryRunConfigError::SystemdCredentialRead {
            path: path.clone(),
            source,
        }
    })?;
    parse_systemd_secret_credential(&contents).map(Some)
}

/// Parses only signing/L2 fields. Canary settings and both live-submit gates
/// must remain in the public EnvironmentFile and cannot be smuggled through
/// systemd credentials.
fn parse_systemd_secret_credential(
    contents: &str,
) -> Result<SystemdSecretValues, CanaryRunConfigError> {
    let mut values = SystemdSecretValues::new();

    for (index, raw_line) in contents.lines().enumerate() {
        let line = index + 1;
        let trimmed = raw_line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }

        let (raw_name, raw_value) = raw_line
            .split_once('=')
            .ok_or(CanaryRunConfigError::InvalidSystemdCredentialEntry { line })?;
        let raw_name = raw_name.trim();
        let name = secret_environment_name(raw_name).ok_or_else(|| {
            CanaryRunConfigError::UnexpectedSystemdCredentialName {
                line,
                name: raw_name.to_owned(),
            }
        })?;
        if values.insert(name, raw_value.to_owned()).is_some() {
            return Err(CanaryRunConfigError::DuplicateSystemdCredentialName { line, name });
        }
    }

    Ok(values)
}

fn secret_environment_name(name: &str) -> Option<&'static str> {
    match name {
        PRIVATE_KEY_ENV => Some(PRIVATE_KEY_ENV),
        API_KEY_ENV => Some(API_KEY_ENV),
        API_SECRET_ENV => Some(API_SECRET_ENV),
        API_PASSPHRASE_ENV => Some(API_PASSPHRASE_ENV),
        API_NONCE_ENV => Some(API_NONCE_ENV),
        _ => None,
    }
}

#[derive(Debug)]
pub enum CanaryRunError {
    InvalidPrivateKey,
    InvalidApiKey,
    InvalidCanaryTokenId,
    Spec(crate::canary::CanarySpecError),
    ClientInitialization(SdkError),
    CredentialDerivation(SdkError),
    Authentication(SdkError),
    Building(SdkError),
    Signing(SdkError),
    Submission(SdkError),
    Lookup(SdkError),
    NegRiskQuery(SdkError),
    MissingContractConfig,
    UnsupportedConstructionAmount,
    OrderHash(OrderHashError),
}

impl fmt::Display for CanaryRunError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidPrivateKey => write!(formatter, "invalid CLOB signing key"),
            Self::InvalidApiKey => write!(formatter, "invalid CLOB L2 API key"),
            Self::InvalidCanaryTokenId => write!(formatter, "invalid canary outcome token ID"),
            Self::Spec(source) => source.fmt(formatter),
            Self::ClientInitialization(source) => {
                write!(formatter, "unable to initialize the CLOB client: {source}")
            }
            Self::CredentialDerivation(source) => write!(
                formatter,
                "unable to derive an existing CLOB L2 API credential; no credential was created: {source}"
            ),
            Self::Authentication(source) => write!(
                formatter,
                "unable to construct an authenticated CLOB client: {source}"
            ),
            Self::Building(source) => write!(formatter, "unable to build the canary order: {source}"),
            Self::Signing(source) => write!(formatter, "unable to sign the canary order: {source}"),
            Self::Submission(source) => {
                write!(formatter, "unable to submit the canary order: {source}")
            }
            Self::Lookup(source) => write!(formatter, "unable to look up the canary order: {source}"),
            Self::NegRiskQuery(source) => write!(
                formatter,
                "unable to resolve the canary token's neg-risk status: {source}"
            ),
            Self::MissingContractConfig => write!(
                formatter,
                "no exchange contract configuration for this chain/neg-risk combination"
            ),
            Self::UnsupportedConstructionAmount => write!(
                formatter,
                "canary construction produced an amount mode it does not support"
            ),
            Self::OrderHash(source) => write!(formatter, "unable to compute the expected order ID: {source}"),
        }
    }
}

impl Error for CanaryRunError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::InvalidPrivateKey
            | Self::InvalidApiKey
            | Self::InvalidCanaryTokenId
            | Self::MissingContractConfig
            | Self::UnsupportedConstructionAmount => None,
            Self::Spec(source) => Some(source),
            Self::ClientInitialization(source)
            | Self::CredentialDerivation(source)
            | Self::Authentication(source)
            | Self::Building(source)
            | Self::Signing(source)
            | Self::Submission(source)
            | Self::Lookup(source)
            | Self::NegRiskQuery(source) => Some(source),
            Self::OrderHash(source) => Some(source),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn systemd_secret_credential_accepts_only_signing_and_l2_material() {
        let values = parse_systemd_secret_credential(
            "# canary settings do not belong here\n\
             POLYCOPY_CLOB_PRIVATE_KEY=0xtest\n\
             POLYCOPY_CLOB_L2_API_KEY=key\n\
             POLYCOPY_CLOB_L2_API_SECRET=secret=with=equals\n\
             POLYCOPY_CLOB_L2_API_PASSPHRASE=passphrase\n",
        )
        .expect("recognized secret fields are accepted");

        assert_eq!(
            values.get(PRIVATE_KEY_ENV).map(String::as_str),
            Some("0xtest")
        );
        assert_eq!(
            values.get(API_SECRET_ENV).map(String::as_str),
            Some("secret=with=equals")
        );
    }

    #[test]
    fn systemd_secret_credential_rejects_public_and_duplicate_fields() {
        assert!(matches!(
            parse_systemd_secret_credential("POLYCOPY_CANARY_CONFIRM_SUBMIT=yes\n"),
            Err(CanaryRunConfigError::UnexpectedSystemdCredentialName { .. })
        ));
        assert!(matches!(
            parse_systemd_secret_credential(
                "POLYCOPY_CLOB_PRIVATE_KEY=first\nPOLYCOPY_CLOB_PRIVATE_KEY=second\n"
            ),
            Err(CanaryRunConfigError::DuplicateSystemdCredentialName { .. })
        ));
        assert!(matches!(
            parse_systemd_secret_credential("POLYCOPY_CLOB_PRIVATE_KEY\n"),
            Err(CanaryRunConfigError::InvalidSystemdCredentialEntry { line: 1 })
        ));
    }

    fn lookup(pairs: Vec<(&'static str, String)>) -> impl Fn(&str) -> Option<String> {
        move |name: &str| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| value.clone())
        }
    }

    fn canary_env(price: &str, size: &str, buy_form: Option<&str>) -> Vec<(&'static str, String)> {
        let mut pairs = vec![
            (PRIVATE_KEY_ENV, "0xtest".to_owned()),
            (API_KEY_ENV, "k".to_owned()),
            (API_SECRET_ENV, "s".to_owned()),
            (API_PASSPHRASE_ENV, "p".to_owned()),
            (TOKEN_ID_ENV, "123456".to_owned()),
            (SIDE_ENV, "BUY".to_owned()),
            (PRICE_ENV, price.to_owned()),
            (SIZE_ENV, size.to_owned()),
            (LABEL_ENV, "lab".to_owned()),
        ];
        if let Some(form) = buy_form {
            pairs.push((BUY_FORM_ENV, form.to_owned()));
        }
        pairs
    }

    #[test]
    fn buy_form_defaults_to_usdc_and_changes_construction_amount() {
        let cfg = CanaryRunConfig::from_lookup(lookup(canary_env("0.50", "5.00", None))).expect("usdc default");
        assert_eq!(cfg.buy_form, CanaryBuyForm::Usdc);
        let amount = construction_amount(&cfg.spec, cfg.buy_form).expect("usdc amount");
        assert_eq!(amount, ClobOrderAmount::BuyMakerUsdc(Decimal::new(5, 0)));

        let cfg = CanaryRunConfig::from_lookup(lookup(canary_env("0.50", "5.00", Some("shares")))).expect("shares form");
        assert_eq!(cfg.buy_form, CanaryBuyForm::Shares);
        let amount = construction_amount(&cfg.spec, cfg.buy_form).expect("shares amount");
        assert_eq!(amount, ClobOrderAmount::BuyTakerShares(Decimal::new(5, 0)));
    }

    #[test]
    fn buy_form_shares_rejects_three_decimal_share_counts() {
        let err = CanaryRunConfig::from_lookup(lookup(canary_env("0.50", "5.001", Some("shares"))));
        let error = match err { Ok(_) => panic!("must reject"), Err(e) => e };
        assert!(matches!(error, CanaryRunConfigError::BuySharePrecision { shares } if shares == Decimal::new(5001, 3)));
    }

    #[test]
    fn buy_form_usdc_keeps_its_cent_rule() {
        let err = CanaryRunConfig::from_lookup(lookup(canary_env("0.50", "5.001", Some("usdc"))));
        let error = match err { Ok(_) => panic!("must reject"), Err(e) => e };
        assert!(matches!(error, CanaryRunConfigError::Spec(_)));
    }

    #[test]
    fn buy_form_is_ignored_for_sells() {
        let mut pairs = canary_env("0.50", "5.00", Some("shares"));
        pairs.retain(|(name, _)| *name != SIDE_ENV);
        pairs.push((SIDE_ENV, "SELL".to_owned()));
        let cfg = CanaryRunConfig::from_lookup(lookup(pairs)).expect("sell accepts shares form value");
        assert_eq!(cfg.effective_buy_form(), CanaryBuyForm::Usdc);
        let amount = construction_amount(&cfg.spec, cfg.buy_form).expect("sell amount");
        assert_eq!(amount, ClobOrderAmount::SellMakerShares(Decimal::new(5, 0)));
    }

    #[test]
    fn worst_case_spend_form_matches_form() {
        let usdc = CanaryRunConfig::from_lookup(lookup(canary_env("0.50", "5.00", Some("usdc")))).unwrap();
        assert_eq!(usdc.worst_case_spend().unwrap(), Decimal::new(5, 0));
        let shares = CanaryRunConfig::from_lookup(lookup(canary_env("0.50", "5.00", Some("shares")))).unwrap();
        // q × price = 5 × 0.5 = 2.5
        assert_eq!(shares.worst_case_spend().unwrap(), Decimal::new(25, 1));
    }

    #[test]
    fn spend_ceiling_is_five_usdc_and_uses_q_times_price_for_shares_form() {
        let over = CanaryRunConfig::from_lookup(lookup(canary_env("0.50", "5.01", Some("usdc")))).unwrap();
        let err = match over.worst_case_spend() {
            Ok(value) if value > max_canary_spend_usdc() => value,
            Ok(value) => panic!("5.01 must exceed 5.00 but was {value}"),
            Err(error) => panic!("5.01 should still parse as a cent-aligned budget: {error:?}"),
        };
        assert!(err > max_canary_spend_usdc());

        let shares = CanaryRunConfig::from_lookup(lookup(canary_env("0.99", "5.01", Some("shares")))).unwrap();
        // q × price = 5.01 × 0.99 = 4.9599
        assert_eq!(shares.worst_case_spend().unwrap(), Decimal::new(49599, 4));
    }

    #[test]
    fn hard_spend_ceiling_is_exactly_five_usdc() {
        let cfg = CanaryRunConfig::from_lookup(lookup(canary_env("0.99", "5.00", Some("usdc")))).unwrap();
        assert_eq!(cfg.worst_case_spend().unwrap(), max_canary_spend_usdc());
        assert_eq!(MAX_CANARY_SPEND_USDC_STR, "5");
    }
}
