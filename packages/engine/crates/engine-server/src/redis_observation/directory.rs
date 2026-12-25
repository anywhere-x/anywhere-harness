//! A fixed-bucket directory of current nonempty live Runs (SV-03).

use std::collections::BTreeMap;

use tokio::time::timeout;

use crate::message_bus::{
    BusError, LiveRunCandidate, LiveScanKey, LiveSnapshot, MAX_LIVE_SCAN_PAGE, Target,
};

use super::{
    MAX_ID_BYTES, RedisObservation,
    connection::{COMMAND_BUDGET, Lane, Request},
    fingerprint,
};

const BUCKETS: u8 = 64;
const MAX_MEMBER_BYTES: usize = 4 * 6 * MAX_ID_BYTES + 13;

pub(super) fn bucket(fingerprint: &str) -> u8 {
    u8::from_str_radix(&fingerprint[..2], 16).expect("SHA-256 prefix is hex") % BUCKETS
}

pub(super) fn prefix(scope: &str, bucket: u8) -> String {
    format!("ao:v4:{{{scope}.{bucket:02x}}}")
}

pub(super) fn key(scope: &str, bucket: u8) -> String {
    format!("{}:live-runs", prefix(scope, bucket))
}

pub(super) fn member(target: Target<'_>, run_id: &str) -> Result<String, BusError> {
    let ids = [target.product_id, target.session_id, target.agent_id, run_id];
    if ids
        .iter()
        .any(|id| id.is_empty() || id.len() > MAX_ID_BYTES)
    {
        return Err(BusError::LiveUnavailable);
    }
    serde_json::to_string(&ids).map_err(|_| BusError::LiveUnavailable)
}

pub(super) fn members(target: Target<'_>, snapshot: &LiveSnapshot) -> Result<String, BusError> {
    let mut counts = BTreeMap::new();
    for item in snapshot.items.values() {
        *counts.entry(item.run_id.as_str()).or_insert(0usize) += 1;
    }
    let members = counts.into_iter()
        .map(|(id, count)| Ok((member(target, id)?, count)))
        .collect::<Result<Vec<_>, BusError>>()?;
    serde_json::to_string(&members).map_err(|_| BusError::LiveUnavailable)
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Position<'a> {
    bucket: u8,
    member: &'a str,
}

impl<'a> Position<'a> {
    fn parse(key: &'a LiveScanKey) -> Result<Self, BusError> {
        let (prefix, member) = key.0.split_once(':').ok_or(BusError::LiveUnavailable)?;
        let bucket = prefix
            .strip_prefix('r')
            .filter(|part| part.len() == 2)
            .and_then(|part| u8::from_str_radix(part, 16).ok())
            .filter(|bucket| *bucket < BUCKETS)
            .ok_or(BusError::LiveUnavailable)?;
        if member.is_empty() || member.len() > MAX_MEMBER_BYTES {
            return Err(BusError::LiveUnavailable);
        }
        Ok(Self { bucket, member })
    }

    fn key(self) -> LiveScanKey {
        LiveScanKey(format!("r{:02x}:{}", self.bucket, self.member))
    }

    fn candidate(self, scope: &str) -> Result<LiveRunCandidate, BusError> {
        if self.member.len() > MAX_MEMBER_BYTES {
            return Err(BusError::LiveUnavailable);
        }
        let [product_id, session_id, agent_id, run_id]: [String; 4] =
            serde_json::from_str(self.member).map_err(|_| BusError::LiveUnavailable)?;
        let target = Target {
            product_id: &product_id,
            session_id: &session_id,
            agent_id: &agent_id,
        };
        let fingerprint = fingerprint(&[scope, &product_id, &session_id, &agent_id])?;
        if bucket(&fingerprint) != self.bucket || member(target, &run_id)? != self.member {
            return Err(BusError::LiveUnavailable);
        }
        Ok(LiveRunCandidate {
            scan_key: self.key(),
            product_id,
            session_id,
            agent_id,
            run_id,
        })
    }
}

impl RedisObservation {
    pub(super) async fn scan_boundary(&self) -> Result<Option<LiveScanKey>, BusError> {
        self.ensure_open()?;
        let mut pipeline = redis::pipe();
        for bucket in 0..BUCKETS {
            pipeline
                .cmd("ZREVRANGE")
                .arg(key(&self.0.scope, bucket))
                .arg(0)
                .arg(0);
        }
        let tails: Vec<Vec<String>> = self
            .0
            .connection
            .run(Lane::Read, Request::Pipeline(pipeline))
            .await?;
        if tails.len() != usize::from(BUCKETS) {
            return Err(BusError::LiveUnavailable);
        }
        for (bucket, rows) in (0..BUCKETS).zip(tails).rev() {
            if let Some(member) = rows.first() {
                return Ok(Some(
                    Position { bucket, member }
                        .candidate(&self.0.scope)?
                        .scan_key,
                ));
            }
        }
        Ok(None)
    }

    pub(super) async fn scan_page(
        &self,
        after: Option<&LiveScanKey>,
        until: &LiveScanKey,
        limit: usize,
    ) -> Result<Vec<LiveRunCandidate>, BusError> {
        self.ensure_open()?;
        if limit > MAX_LIVE_SCAN_PAGE {
            return Err(BusError::AtCapacity);
        }
        let after = after.map(Position::parse).transpose()?;
        let until = Position::parse(until)?;
        if limit == 0 || after.is_some_and(|after| after >= until) {
            return Ok(Vec::new());
        }
        timeout(COMMAND_BUDGET, self.read_page(after, until, limit))
            .await
            .map_err(|_| BusError::Unavailable)?
    }

    async fn read_page(
        &self,
        after: Option<Position<'_>>,
        until: Position<'_>,
        limit: usize,
    ) -> Result<Vec<LiveRunCandidate>, BusError> {
        let first = after.map_or(0, |after| after.bucket);
        let mut pipeline = redis::pipe();
        let ranges: Vec<_> = (first..=until.bucket)
            .map(|bucket| {
                let lower = after
                    .filter(|after| after.bucket == bucket)
                    .map_or_else(|| "-".to_owned(), |after| format!("({}", after.member));
                let upper = if until.bucket == bucket {
                    format!("[{}", until.member)
                } else {
                    "+".to_owned()
                };
                let key = key(&self.0.scope, bucket);
                pipeline.cmd("ZLEXCOUNT").arg(&key).arg(&lower).arg(&upper);
                (bucket, key, lower, upper)
            })
            .collect();
        let counts: Vec<u64> = self
            .0
            .connection
            .run(Lane::Read, Request::Pipeline(pipeline))
            .await?;
        if counts.len() != ranges.len() {
            return Err(BusError::LiveUnavailable);
        }
        for ((bucket, key, lower, upper), count) in ranges.into_iter().zip(counts) {
            if count == 0 {
                continue;
            }
            let mut cmd = redis::cmd("ZRANGEBYLEX");
            cmd.arg(key)
                .arg(lower)
                .arg(upper)
                .arg("LIMIT")
                .arg(0)
                .arg(limit);
            let rows: Vec<String> = self
                .0
                .connection
                .run(Lane::Read, Request::Command(cmd))
                .await?;
            // A concurrent retirement may vanish between counting and reading.
            if !rows.is_empty() {
                return rows
                    .iter()
                    .map(|member| Position { bucket, member }.candidate(&self.0.scope))
                    .collect();
            }
        }
        Ok(Vec::new())
    }
}
