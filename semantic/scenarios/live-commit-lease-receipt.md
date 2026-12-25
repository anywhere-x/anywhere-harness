---
id: live-commit-lease-receipt
title: Live publication reuses the verified successful commit of the same execution right
proves: [L-03, L-04, R-09, SV-13, MB-06]
---

English | [中文](live-commit-lease-receipt.zh.md)

## Given

In an isolated database an agent is executing, and the live publisher is bound to its product, session, agent, run and lease credential. The real Store has completed the first input intake. An observer has seen the live marker of the first step, and the publisher has verified the execution right by the original path.

## When

1. The first step's model result and step end are committed successfully in the Store. The committer keeps the monotonic moment from before the call was initiated, hands back the real remaining lease duration, and passes the success receipt of the same identity to the publisher.
2. After delivering that receipt late, publish the next step's marker within one second of this commit call's starting point, after the re-check point of the original publication verification.
3. Revoke the old credential, and hand the publisher later progress once this sample is more than one second past its original starting point.
4. Deliver separately a sample that has already expired on arrival, an illegal or insufficient safety-margin remaining lease duration, a receipt of another product or session or agent or run or credential, or a receipt of an older version.
5. Deliver an earlier successful commit receipt late, after the publisher has already gone silent or received a persistent terminal state.

## Then

- The second step's marker is published normally, with no extra lease query; the data still comes from the real Store's commit receipt, not from an execution right inferred from the message body or the arrival timing.
- The freshness period is counted from the original call's starting point, and neither forwarding nor receiving the result restarts it. Progress more than one second old MUST query the database by the original path; when the old credential has been invalidated, that progress is not published.
- An illegal margin, a wrong identity, a wrong credential and an old version can none of them extend the verification window. The publication budget and the Runtime's stop safety margin keep their original rules.
- A publisher that has gone silent or already reached a terminal state cannot be resurrected by the receipt, and old progress does not reappear in the snapshot.
- Tests wait for states with events and an explicitly advanced test clock, not with a fixed sleep; the call counts are recorded by a counter outside the real Store.

## Glossary

- Execution-right sample: the fact that the database has verified that one exact credential is still valid, together with its original timing starting point; it is not a new lease.
- Freshness period: the time for which the sample can stand in for a repeated query at most; it cannot restart because of forwarding.
- Silence: the publisher has stopped delivering progress, and a successful old receipt cannot lift it either.
