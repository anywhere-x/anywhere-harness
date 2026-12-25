---
id: process-waiter-resource-capacity
title: Background observation saturates, and the underlying resource slot is kept after cancellation
proves: [BP-11]
---

English | [中文](process-waiter-resource-capacity.zh.md)

## Given

An engine node has background-process registrations exceeding the fixed observation capacity; the native calls by which the device reads results may temporarily not return.

## When

1. The node patrols the registrations, and while the observation capacity is full patrols the later registrations that have not yet obtained a slot for five consecutive rounds.
2. After an observed round ends, patrol the later registrations again; repeat three observation time slices.
3. Cancel a local observation waiting on a native call, keeping the underlying call unreturned, and attempt to start new native calls several times.
4. Let the underlying call actually return, then attempt a new native call.

## Then

- Local observations in one process are at most five hundred and twelve at the same time; when saturated no new observation is admitted, the background registrations are still kept, positions that have not obtained a slot neither advance nor reset because of idle patrol; registrations beyond the capacity can all still be observed after repeated saturated patrol.
- A local cancellation returns in time, terminating neither the device process nor settling a late result; the native call slot stays occupied until the underlying native call actually ends.
- When native call slots are used up, repeated cancellation and retry produce no more native work; after the actual return only the slot actually borrowed this time is given back, and capacity MUST NOT be returned to a slot manager substituted by a later caller.
- Multiple nodes can still observe the same registration repeatedly, keeping the existing database's idempotent settlement; the observation upper bound of N nodes is N×512.
