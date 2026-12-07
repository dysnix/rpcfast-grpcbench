use super::{grpc, CollectorContext};
use crate::config::{Endpoint, Protocol};
use crate::observation::{EndpointKey, Timing};
use crate::proto::omen::{
    a_rpc_client::ARpcClient, client_message::Msg, server_message::Payload,
    subscription_request::Kind, AckReason, ClientMessage, ErrorCode, SubscriptionRequest,
    TransactionEncoding, TransactionSubscription,
};
use anyhow::{Context, Result};
use futures::{channel::mpsc::unbounded, SinkExt};
use solana_sdk::{pubkey::Pubkey, signature::Signature};
use std::str::FromStr;
use std::time::{Duration, Instant};
use tracing::{error, info};

const SUB_ID: u32 = 0;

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
                        protocol = Protocol::Omen.as_str(),
                        "Omen authentication failed (is this egress IP registered for Omen in this metro?): {error:#}. Not retrying"
                    );
                    break;
                }
                error!(
                    endpoint = endpoint.alias,
                    protocol = Protocol::Omen.as_str(),
                    "Omen collector failed: {error:#}. Retrying in {}s",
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
    // Omen authenticates by egress IP only and expects no x-token metadata.
    let channel = grpc::build_channel(&endpoint.url, ctx.buffer_size).await?;
    let mut client = ARpcClient::new(channel);

    let (mut subscribe_tx, subscribe_rx) = unbounded();
    subscribe_tx
        .send(subscribe_message(&ctx.account_include)?)
        .await?;
    let mut stream = client
        .subscribe(subscribe_rx)
        .await
        .context("subscribe to Omen transactions")?
        .into_inner();
    info!(
        endpoint = endpoint.alias,
        url = endpoint.url,
        "Omen stream connected"
    );

    let endpoint_key = EndpointKey::new(Protocol::Omen, endpoint.alias.clone());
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
        let Some(message) = message.context("receive Omen message")? else {
            anyhow::bail!("server closed stream");
        };
        match message.payload {
            Some(Payload::BinaryTransaction(transaction)) => {
                let signature = Signature::try_from(transaction.signature.as_slice())
                    .context("decode Omen signature")?
                    .to_string();
                last_tx = Instant::now();
                ctx.store
                    .record(ctx.phase(), signature, endpoint_key.clone(), timing);
            }
            Some(Payload::Ack(ack)) if !ack.accepted => {
                anyhow::bail!(
                    "subscription {} refused: {}",
                    ack.sub_id,
                    AckReason::try_from(ack.reason)
                        .map_or("unknown reason", |reason| reason.as_str_name())
                );
            }
            Some(Payload::Error(stream_error)) => {
                anyhow::bail!(
                    "stream error {}: {} (retry after {} ms)",
                    ErrorCode::try_from(stream_error.code)
                        .map_or("unknown code", |code| code.as_str_name()),
                    stream_error.message,
                    stream_error.retry_after_ms
                );
            }
            _ => {}
        }
    }
}

/// Builds the transaction subscription. Votes stay included, matching the
/// other collectors, so every endpoint races over the same signature set.
fn subscribe_message(account_include: &[String]) -> Result<ClientMessage> {
    let account_include = account_include
        .iter()
        .map(|account| {
            Pubkey::from_str(account)
                .map(|key| key.to_bytes().to_vec())
                .with_context(|| format!("invalid account_include key {account}"))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(ClientMessage {
        msg: Some(Msg::Subscribe(SubscriptionRequest {
            sub_id: SUB_ID,
            kind: Some(Kind::Transactions(TransactionSubscription {
                account_include,
                exclude_votes: false,
                encoding: TransactionEncoding::Binary as i32,
                ..Default::default()
            })),
            policy: None,
        })),
    })
}

#[cfg(test)]
mod tests {
    use super::{subscribe_message, Kind, Msg, SUB_ID};
    use crate::proto::omen::TransactionEncoding;

    #[test]
    fn subscribe_message_sends_raw_account_keys() {
        let account = "CAMMCzo5YL8w4VFF8KVHrK22GGUsp5VTaW7grrKgrWqK".to_string();
        let message = subscribe_message(&[account]).expect("subscribe message");
        let Some(Msg::Subscribe(request)) = message.msg else {
            panic!("expected subscribe message");
        };
        assert_eq!(request.sub_id, SUB_ID);
        let Some(Kind::Transactions(filter)) = request.kind else {
            panic!("expected transaction subscription");
        };
        assert_eq!(filter.account_include.len(), 1);
        assert_eq!(filter.account_include[0].len(), 32);
        assert!(!filter.exclude_votes);
        assert_eq!(filter.encoding, TransactionEncoding::Binary as i32);
    }

    #[test]
    fn subscribe_message_rejects_invalid_key() {
        assert!(subscribe_message(&["not-a-key".to_string()]).is_err());
    }
}
