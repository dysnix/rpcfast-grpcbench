use super::{grpc, CollectorContext};
use crate::config::{Endpoint, Protocol};
use crate::observation::{EndpointKey, Timing};
use crate::proto::yellowstone_deshred::{
    geyser_client::GeyserClient, subscribe_update_deshred::UpdateOneof, SubscribeDeshredRequest,
    SubscribeRequestFilterDeshredTransactions, SubscribeRequestPing,
};
use anyhow::{Context, Result};
use futures::{channel::mpsc::unbounded, SinkExt};
use solana_sdk::signature::Signature;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tracing::{error, info};

pub async fn run(endpoint: Endpoint, ctx: CollectorContext) {
    let mut retry_delay = Duration::from_secs(2);
    while !ctx.cancel.is_cancelled() {
        let result = tokio::select! {
            _ = ctx.cancel.cancelled() => break,
            result = subscribe_once(&endpoint, &ctx) => result,
        };
        match result {
            Ok(()) => retry_delay = Duration::from_secs(2),
            Err(error) => {
                if ctx.cancel.is_cancelled() {
                    break;
                }
                if grpc::is_auth_error(&error) {
                    error!(
                        endpoint = endpoint.alias,
                        protocol = Protocol::YellowstoneDeshred.as_str(),
                        "Yellowstone deshred authentication failed: {error:#}. Not retrying"
                    );
                    break;
                }
                error!(
                    endpoint = endpoint.alias,
                    protocol = Protocol::YellowstoneDeshred.as_str(),
                    "Yellowstone deshred collector failed: {error:#}. Retrying in {}s",
                    retry_delay.as_secs()
                );
                tokio::select! {
                    _ = tokio::time::sleep(retry_delay) => {}
                    _ = ctx.cancel.cancelled() => break,
                }
                retry_delay = (retry_delay * 2).min(Duration::from_secs(30));
            }
        }
    }
}

async fn subscribe_once(endpoint: &Endpoint, ctx: &CollectorContext) -> Result<()> {
    let channel = grpc::build_channel(&endpoint.url, ctx.buffer_size).await?;
    let token = grpc::parse_x_token(&endpoint.token)?;
    let mut client = GeyserClient::with_interceptor(channel, move |request| {
        Ok(grpc::with_x_token(request, token.as_ref()))
    });

    let request = subscribe_request(&ctx.account_include, None);
    let (mut subscribe_tx, subscribe_rx) = unbounded();
    subscribe_tx.send(request).await?;
    let mut stream = client
        .subscribe_deshred(subscribe_rx)
        .await
        .context("subscribe to Yellowstone deshred transactions")?
        .into_inner();
    info!(
        endpoint = endpoint.alias,
        url = endpoint.url,
        "Yellowstone deshred stream connected"
    );

    let endpoint_key = EndpointKey::new(Protocol::YellowstoneDeshred, endpoint.alias.clone());
    let mut last_tx = Instant::now();

    loop {
        let message = tokio::select! {
            biased;
            _ = ctx.cancel.cancelled() => return Ok(()),
            _ = tokio::time::sleep(ctx.no_tx_timeout) => {
                if last_tx.elapsed() >= ctx.no_tx_timeout {
                    anyhow::bail!("no transactions for {:?}", ctx.no_tx_timeout);
                }
                continue;
            }
            message = stream.message() => message,
        };
        let timing = Timing::now(None, None);
        let Some(message) = message.context("receive Yellowstone deshred message")? else {
            anyhow::bail!("server closed stream");
        };
        match message.update_oneof {
            Some(UpdateOneof::DeshredTransaction(update)) => {
                let Some(transaction) = update.transaction else {
                    continue;
                };
                let signature = Signature::try_from(transaction.signature.as_slice())
                    .context("decode Yellowstone deshred signature")?
                    .to_string();
                last_tx = Instant::now();
                ctx.store
                    .record(ctx.phase(), signature, endpoint_key.clone(), timing);
            }
            Some(UpdateOneof::Ping(_)) => {
                subscribe_tx
                    .send(subscribe_request(&ctx.account_include, Some(1)))
                    .await
                    .context("respond to Yellowstone deshred ping")?;
            }
            _ => {}
        }
    }
}

fn subscribe_request(accounts: &[String], ping_id: Option<i32>) -> SubscribeDeshredRequest {
    SubscribeDeshredRequest {
        deshred_transactions: if ping_id.is_none() {
            HashMap::from([(
                "bench".to_string(),
                SubscribeRequestFilterDeshredTransactions {
                    account_include: accounts.to_vec(),
                    ..Default::default()
                },
            )])
        } else {
            HashMap::new()
        },
        ping: ping_id.map(|id| SubscribeRequestPing { id }),
    }
}

#[cfg(test)]
mod tests {
    use super::subscribe_request;

    #[test]
    fn initial_request_forwards_shared_account_filter() {
        let request = subscribe_request(&["account".to_string()], None);
        assert_eq!(
            request.deshred_transactions["bench"].account_include,
            vec!["account"]
        );
        assert!(request.ping.is_none());
    }

    #[test]
    fn ping_reply_carries_no_filter() {
        let request = subscribe_request(&["account".to_string()], Some(1));
        assert!(request.deshred_transactions.is_empty());
        assert_eq!(request.ping.map(|ping| ping.id), Some(1));
    }
}
