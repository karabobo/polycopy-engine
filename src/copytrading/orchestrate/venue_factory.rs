use super::*;

async fn fetch_market_close_rows(
    url: &str,
    condition_id: &str,
) -> Result<Vec<serde_json::Value>, String> {
    static HTTP: tokio::sync::OnceCell<reqwest::Client> = tokio::sync::OnceCell::const_new();
    HTTP.get_or_try_init(|| async { reqwest::Client::builder().build() })
        .await
        .map_err(|e| e.to_string())?
        .get(url)
        .timeout(std::time::Duration::from_secs(5))
        .query(&[("condition_ids", condition_id)])
        .send()
        .await
        .map_err(|e| e.to_string())?
        .error_for_status()
        .map_err(|e| e.to_string())?
        .json()
        .await
        .map_err(|e| e.to_string())
}

/// Signing follows the adapter's `POLYCOPY_V2_MARKETS` setting; it defaults to
/// refusing V2 markets (EXEC-30) and is enabled only with a V2 BUY cap.
fn v2_market_policy(
    adapter: &crate::venue::intl_clob_exec::IntlClobCopyAdapter,
) -> crate::copytrading::prepare::V2MarketPolicy {
    if adapter.v2_orders_enabled() {
        crate::copytrading::prepare::V2MarketPolicy::SignPositionOrders
    } else {
        crate::copytrading::prepare::V2MarketPolicy::Refuse
    }
}

#[allow(clippy::manual_async_fn)]
impl EnvelopeFactory for crate::venue::intl_clob_exec::IntlClobCopyAdapter {
    fn prepare_post_only_gtd<'a>(
        &'a self,
        decision: &'a SizedDecision,
        expires_at: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<PreparedOrderEnvelope, String>> + Send + 'a>> {
        Box::pin(async move {
            let resolver = crate::copytrading::prepare::SdkNegRiskResolver {
                client: self.client(),
            };
            let preparer = crate::copytrading::prepare::EnvelopePreparer {
                client: self.client(),
                signer: self.signer(),
                neg_risk_resolver: &resolver,
                v2_markets: v2_market_policy(self),
            };
            preparer
                .prepare_post_only_gtd(decision, expires_at)
                .await
                .map(|p| p.envelope)
                .map_err(|e| e.to_string())
        })
    }
    fn warm_gtd_market<'a>(
        &'a self,
        condition_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let _ = self.cached_market(condition_id).await;
        })
    }
    fn warm_metadata<'a>(
        &'a self,
        token_id: &'a str,
        condition_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move { self.warm_token_metadata(token_id, Some(condition_id)).await })
    }

    fn prepare(
        &self,
        decision: &SizedDecision,
    ) -> impl std::future::Future<Output = Result<PreparedOrderEnvelope, String>> + Send {
        let client = self.client().clone();
        let signer = self.signer().clone();
        let decision = decision.clone();
        async move {
            let resolver = crate::copytrading::prepare::SdkNegRiskResolver { client: &client };
            let preparer = crate::copytrading::prepare::EnvelopePreparer {
                client: &client,
                signer: &signer,
                neg_risk_resolver: &resolver,
                v2_markets: v2_market_policy(self),
            };
            preparer
                .prepare(&decision)
                .await
                .map(|prepared| prepared.envelope)
                .map_err(|error| error.to_string())
        }
    }

    fn sweep_quote_for_no_fak_retry<'a>(
        &'a self,
        token_id: &'a str,
        target_shares: Decimal,
    ) -> Pin<Box<dyn Future<Output = Result<NoFakSweepQuote, String>> + Send + 'a>> {
        let client = self.client().clone();
        let token_id = token_id.to_owned();
        Box::pin(async move {
            let token_id = token_id
                .parse::<alloy::primitives::U256>()
                .map_err(|_| "invalid outcome token ID for no-FAK best-ask retry".to_owned())?;
            let request =
                polymarket_client_sdk_v2::clob::types::request::OrderBookSummaryRequest::builder()
                    .token_id(token_id)
                    .build();
            let book = client
                .order_book(&request)
                .await
                .map_err(|error| format!("fresh order-book read failed: {error}"))?;
            no_fak_sweep_quote(
                book.asks.into_iter().map(|level| (level.price, level.size)),
                target_shares,
            )
        })
    }

    fn cached_gtd_minimum_order_size(&self, condition_id: &str) -> Option<Decimal> {
        self.cached_market_only(condition_id)
            .map(|market| market.minimum_order_size)
    }

    fn market_spec_until_close<'a>(
        &'a self,
        condition_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<GtdMarketSpec, String>> + Send + 'a>> {
        Box::pin(async move {
            let market = self.cached_market(condition_id).await?;
            let mut spec = derive_gtd_market_spec(&market, Utc::now())?;
            let rows = crate::venue::telemetry::measure(
                "gtd_market_close_fetch",
                fetch_market_close_rows("https://gamma-api.polymarket.com/markets", condition_id),
            )
            .await?;
            spec.expires_at = crate::venue::market_close::expiration(
                &rows,
                condition_id,
                &market.market_slug,
                Utc::now(),
            )?;
            Ok(spec)
        })
    }

    fn market_spec_for_gtd<'a>(
        &'a self,
        condition_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<GtdMarketSpec, String>> + Send + 'a>> {
        Box::pin(async move {
            let market = self.cached_market(condition_id).await?;
            derive_gtd_market_spec(&market, Utc::now())
        })
    }

    fn prepare_post_only_gtd_buy<'a>(
        &'a self,
        decision: &'a SizedDecision,
        expires_at: DateTime<Utc>,
    ) -> Pin<Box<dyn Future<Output = Result<PreparedOrderEnvelope, String>> + Send + 'a>> {
        let client = self.client().clone();
        let signer = self.signer().clone();
        let decision = decision.clone();
        Box::pin(async move {
            let resolver = crate::copytrading::prepare::SdkNegRiskResolver { client: &client };
            let preparer = crate::copytrading::prepare::EnvelopePreparer {
                client: &client,
                signer: &signer,
                neg_risk_resolver: &resolver,
                v2_markets: v2_market_policy(self),
            };
            preparer
                .prepare_post_only_gtd_buy(&decision, expires_at)
                .await
                .map(|prepared| prepared.envelope)
                .map_err(|error| error.to_string())
        })
    }

    fn fetch_best_ask_for_maker_only<'a>(
        &'a self,
        token_id: &'a str,
        leader_price: Decimal,
    ) -> Pin<Box<dyn Future<Output = Result<BookObservation, String>> + Send + 'a>> {
        let client = self.client().clone();
        let token_id = token_id.to_owned();
        Box::pin(async move {
            let token_id = token_id
                .parse::<alloy::primitives::U256>()
                .map_err(|_| "invalid outcome token ID for best-ask lookup".to_owned())?;
            let request =
                polymarket_client_sdk_v2::clob::types::request::OrderBookSummaryRequest::builder()
                    .token_id(token_id)
                    .build();
            let book = client
                .order_book(&request)
                .await
                .map_err(|error| format!("fresh order-book read failed: {error}"))?;
            observe_book(
                book.bids.into_iter().map(|level| (level.price, level.size)),
                book.asks.into_iter().map(|level| (level.price, level.size)),
                leader_price,
                Utc::now(),
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use super::fetch_market_close_rows;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    #[tokio::test]
    async fn market_close_refresh_uses_one_connection_and_reads_each_response() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/markets", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            for value in [1, 2] {
                let mut line = String::new();
                loop {
                    line.clear();
                    assert!(stream.read_line(&mut line).await.unwrap() > 0);
                    if line == "\r\n" {
                        break;
                    }
                }
                let reply = format!("HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n[{value}]");
                stream.get_mut().write_all(reply.as_bytes()).await.unwrap();
            }
        });
        for value in [1, 2] {
            assert_eq!(
                fetch_market_close_rows(&url, "synthetic").await.unwrap(),
                vec![serde_json::json!(value)]
            );
        }
        server.await.unwrap();
    }
}
