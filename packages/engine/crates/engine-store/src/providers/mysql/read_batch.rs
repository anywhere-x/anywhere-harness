use std::{collections::VecDeque, future::Future};
use super::{Checkout, MysqlProvider};
use crate::store::{
    read_batch::{MAX_BATCH, Pending, ReadPolicy, ReadQueue, Reply, deliver, send_error},
    StoreError,
};
// Covers command framing and the bound JSON parameter's length and type metadata.
const PACKET_OVERHEAD: usize = 32;
pub(in crate::providers::mysql) use crate::store::read_batch::MAX_IDENTIFIER_BYTES;

pub(in crate::providers::mysql) trait BatchRead: serde::Serialize + Sized + Send + 'static {
    type Output: Send + 'static;
    // Document reads may gather without occupying a connection. Their
    // payload cap and per-member authorization remain specific to each read.
    const GATHER_DOCUMENTS: bool = false;
    const SQL: &'static str;
    const MAX_REQUESTS: usize = MAX_BATCH;

    // Only execution checks opt into a window based on distinct sessions.
    fn execution_session(&self) -> Option<&str> { None }

    fn read_policy() -> ReadPolicy<Self> {
        let mut policy = if Self::GATHER_DOCUMENTS {
            ReadPolicy::documents()
        } else {
            ReadPolicy::execution(Self::execution_session)
        };
        policy.limit = Self::MAX_REQUESTS;
        policy
    }

    fn statement_bytes() -> usize { Self::SQL.len() }

    fn read_one(self, conn: Checkout) -> impl Future<Output = Result<Self::Output, StoreError>> + Send;

    /// Return a result for every request, in input order.
    fn read_batch(
        conn: Checkout,
        json: String,
    ) -> impl Future<Output = Result<Vec<Self::Output>, StoreError>> + Send;
}

pub(in crate::providers::mysql) struct ReadBatcher<R: BatchRead>(ReadQueue<R, R::Output>);

impl<R: BatchRead> Default for ReadBatcher<R> {
    fn default() -> Self { Self(ReadQueue::new()) }
}

impl<R: BatchRead> ReadBatcher<R> {
    pub(super) fn for_observers(connections: u32) -> Self {
        Self(ReadQueue::for_observers(connections))
    }

    fn policy() -> ReadPolicy<R> {
        R::read_policy()
    }

    pub(in crate::providers::mysql) async fn read(
        &self, provider: &MysqlProvider, check: R,
    ) -> Result<R::Output, StoreError> {
        let owner = provider.clone();
        // Checkout contains the driver handshake. Box the entire queued read,
        // not just the SQL operation, to keep it out of the caller's Run future.
        Box::pin(self.0.dispatch(check, Self::policy(), provider.checkout(), move |conn, pending| {
            dispatch_packets(owner, conn, pending)
        })).await
    }
}

async fn dispatch_packets<R: BatchRead>(
    provider: MysqlProvider, conn: Result<Checkout, StoreError>, mut pending: Vec<Pending<R, R::Output>>,
) {
    if pending.len() == 1 {
        let Pending { check, reply } = pending.pop().expect("one pending read");
        let result = match conn {
            Ok(conn) => check.read_one(conn).await,
            Err(error) => Err(error),
        };
        let _ = reply.send(result);
        return;
    }

    let conn = match conn {
        Ok(conn) => conn,
        Err(error) => {
            send_error(pending.into_iter().map(|request| request.reply), error);
            return;
        }
    };
    let mut pending = VecDeque::from(pending);
    let mut replies = Vec::new();
    let result = provider.bounded(read_packet_groups(&provider, conn, &mut pending, &mut replies)).await;
    if let Err(error) = result {
        send_error(replies.into_iter().chain(pending.into_iter().map(|item| item.reply)), error);
    }
}

async fn read_packet_groups<R: BatchRead>(
    provider: &MysqlProvider,
    initial: Checkout,
    pending: &mut VecDeque<Pending<R, R::Output>>,
    replies: &mut Vec<Reply<R::Output>>,
) -> Result<(), StoreError> {
    let mut initial = Some(initial);
    while !pending.is_empty() {
        let conn = match initial.take() {
            Some(conn) => conn,
            None => tokio::select! {
                biased;
                () = async {
                    for request in pending.iter_mut() {
                        request.reply.closed().await;
                    }
                } => return Ok(()),
                conn = provider.checkout() => conn?,
            },
        };
        pending.retain(|request| !request.reply.is_closed());
        let Some(Pending { check, reply }) = pending.pop_front() else { break; };
        replies.push(reply);
        // A replacement connection can lower the shared limit during checkout.
        let budget = provider.packet_limit().saturating_sub(PACKET_OVERHEAD);
        let json = if R::statement_bytes() <= budget && !pending.is_empty() {
            let first = serde_json::to_string(&check).map_err(StoreError::backend)?;
            let mut json = String::from("[");
            json.push_str(&first);
            while let Some(next) = pending.front() {
                let encoded = serde_json::to_string(&next.check).map_err(StoreError::backend)?;
                // Leave room for the comma and the closing bracket.
                if json.len() + encoded.len() + 2 > budget {
                    break;
                }
                json.push(',');
                json.push_str(&encoded);
                replies.push(pending.pop_front().expect("next pending read").reply);
            }
            json.push(']');
            (replies.len() > 1).then_some(json)
        } else {
            None
        };
        // Each packet returns independently. Cancellation of all its waiters
        // drops the read through the normal checkout cleanup.
        let result = tokio::select! {
            biased;
            () = async {
                for reply in replies.iter_mut() {
                    reply.closed().await;
                }
            } => {
                replies.clear();
                continue;
            }
            result = async move {
                match json {
                    Some(json) => R::read_batch(conn, json).await,
                    None => check.read_one(conn).await.map(|row| vec![row]),
                }
            } => result,
        };
        deliver(replies, result);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::read_batch::{coalesce, gather_until};
    use std::sync::Arc;
    use tokio::{sync::{Mutex as AsyncMutex, oneshot}, time::{Duration, Instant}};
    use std::task::Poll;

    #[test]
    fn only_recent_observer_activity_opens_a_short_window() {
        let first = Instant::now();
        assert_eq!(gather_until(None, first), None);
        let second = first + Duration::from_millis(2);
        assert_eq!(gather_until(Some(first), second), Some(second + Duration::from_millis(1)));
        assert_eq!(gather_until(Some(first), first + Duration::from_secs(1)), None);
    }

    // @proves SV-03 MB-01
    #[tokio::test]
    async fn repeated_publication_and_resume_reads_gather_before_checkout() {
        use crate::providers::mysql::observe::{publications::PublicationRead, resume::ResumeRead};
        fn exercise<R: BatchRead + serde::de::DeserializeOwned>(encoded: &str) {
            let queue = ReadBatcher::<R>::default();
            let submit = || {
                let (reply, response) = oneshot::channel();
                let batch = queue.0.enqueue(Pending { check: serde_json::from_str(encoded).unwrap(), reply }, ReadBatcher::<R>::policy());
                (batch, response)
            };
            let (quiet, _) = submit();
            assert!(quiet.gather_until.is_none());
            drop(quiet);
            // Pin the previous arrival inside a burst without a timing race.
            queue.0.pin_arrivals(Instant::now() + Duration::from_secs(1));
            let (first, _reply) = submit();
            let until = first.gather_until.expect("a burst gets a bounded pre-checkout window");
            let mut peers = Vec::new();
            for _ in 1..R::MAX_REQUESTS {
                let (peer, reply) = submit();
                assert!(Arc::ptr_eq(&peer, &first));
                assert_eq!(peer.gather_until, Some(until));
                peers.push(reply);
            }
            let (next, _) = submit();
            assert!(!Arc::ptr_eq(&first, &next));
        }
        exercise::<PublicationRead>(r#"["p","s","a",1,2]"#);
        exercise::<ResumeRead>(r#"{"product":"p","session":"s","agent":"a","auth_version":1,"key_version":1,"floor":1,"attach":false}"#);
    }

    // @proves CF-03 L-04
    #[test]
    fn staggered_authority_reads_gather_only_during_a_multi_session_burst() {
        use crate::providers::mysql::config_provenance::ProvenanceCheck;
        let queue = ReadBatcher::<ProvenanceCheck>::default();
        let submit = |session: &str| {
            let check = serde_json::from_value(serde_json::json!({
                "product_id":"p", "session_id":session, "agent_id":"a", "config_seq":1,
            })).unwrap();
            let (reply, response) = oneshot::channel();
            (queue.0.enqueue(Pending { check, reply }, ReadBatcher::<ProvenanceCheck>::policy()), response)
        };
        let pin = Instant::now() + Duration::from_secs(10);
        for session in ["one", "two", "one", "two"] {
            assert!(submit(session).0.gather_until.is_none());
            queue.0.pin_arrivals(pin);
        }
        let (first, _first_reply) = submit("three");
        let deadline = first.gather_until.expect("three recently active sessions should gather");
        let (next, _next_reply) = submit("four");
        assert!(Arc::ptr_eq(&first, &next));
        assert_eq!(next.gather_until, Some(deadline));
    }

    #[tokio::test]
    async fn overlapping_reads_wait_for_the_previous_dispatch_but_not_a_stalled_one() {
        let lane = Arc::new(AsyncMutex::new(()));
        let busy = lane.clone().lock_owned().await;
        let mut waiting = Box::pin(coalesce(&lane));
        std::future::poll_fn(|cx| {
            assert!(waiting.as_mut().poll(cx).is_pending(), "keep the batch open before checkout");
            Poll::Ready(())
        }).await;
        drop(busy);
        let next = waiting.await.expect("early completion releases the next dispatch");
        let bypass = tokio::time::timeout(std::time::Duration::from_secs(2), coalesce(&lane))
            .await.expect("a long-running query cannot block the next batch");
        assert!(bypass.is_none());
        drop(next);
        assert!(coalesce(&lane).await.is_some());
    }
}
