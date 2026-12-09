//! The GC lease every sweep removes under, and writing around it.
//!
//! The lease is `{"owner": <id>, "expires": <unix time>}` under
//! `__gc_lease__`. A record whose expiry has passed, or that doesn't
//! decode, is no lease, so a sweep that dies holding one blocks the
//! store only until it expires. A sweep takes the lease by writing a
//! record of its own, and every write a sweep must not interleave with
//! expects the record its writer read after waiting any live lease out.
//! So no such write lands while a sweep removes, and one that lands
//! between its pieces carries what protects it: a commit's batch, its
//! in-flight marker, which the sweep reads again before the next piece.
//!
//! A sweep renews its record while it runs, so a live sweep's lease
//! never lapses and the TTL only bounds what a dead one costs. A writer
//! that finds a record lapsed but never released (its sweep died, or
//! stalled past it) marks it released before writing. That changes the
//! record a stalled sweep holds, so its next renewal and its removals,
//! which expect that record, fail: it can't remove what was decided
//! before writes it never saw.

use crate::json::Value;
use crate::layout::{GC_LEASE_KEY, STORAGE_VERSION_KEY};
use crate::machine::{Cas, HostFailed, Io, Write};
use crate::store::{dumps, safe_loads};

/// Seconds an in-flight marker protects an unpublished commit.
pub const IN_FLIGHT_TTL: f64 = 600.0;

/// Seconds a writer sleeps between checks while a lease is live: the
/// store has no wait primitive, so waiting is polling.
pub const GC_WAIT_POLL: f64 = 0.05;

/// When the lease in `raw` runs out; 0 for no lease. Bytes that aren't
/// a record with a numeric expiry count as expired, so damage under the
/// key never wedges the store.
pub fn lease_expiry(raw: Option<&[u8]>) -> f64 {
    let Some(record) = raw.and_then(safe_loads) else {
        return 0.0;
    };
    match record.get("expires") {
        Some(Value::Int(n)) => *n as f64,
        Some(Value::BigInt(digits)) => digits.parse().unwrap_or(0.0),
        Some(Value::Float(x)) => *x,
        _ => 0.0,
    }
}

/// The record a lease is given up as: its owner's, expired at 0. A
/// released record is never deleted, so a write that expects the record
/// a sweep held can never match again.
pub fn released(raw: &[u8]) -> Vec<u8> {
    let owner = safe_loads(raw)
        .and_then(|r| r.get("owner").cloned())
        .unwrap_or(Value::Null);
    dumps(&Value::Object(vec![
        ("owner".into(), owner),
        ("expires".into(), Value::Int(0)),
    ]))
}

/// Wait until no live lease is held, and return the lease record then:
/// what a write that must not land under a sweep expects the key to
/// hold. `raw` is the record if the caller has just read it; otherwise
/// this reads it. While a lease is live this polls, sleeping at most
/// until that lease's own expiry. A lease that lapsed without being
/// released is released here first, fencing off the sweep that held
/// it, and the released record is returned.
pub async fn wait_for_gc(
    io: &Io,
    raw: Option<Option<Vec<u8>>>,
) -> Result<Option<Vec<u8>>, HostFailed> {
    let mut raw = match raw {
        Some(raw) => raw,
        None => io.get_one(GC_LEASE_KEY).await?,
    };
    while let Some(record) = &raw {
        let expiry = lease_expiry(Some(record));
        let remaining = expiry - io.wall();
        if remaining > 0.0 {
            io.wait(remaining.min(GC_WAIT_POLL)).await?;
        } else if expiry > 0.0 {
            // Lapsed, never released: release it, or read what beat us.
            let ours = released(record);
            let cas = Cas {
                expect: vec![(GC_LEASE_KEY.to_string(), raw.clone())],
                writes: vec![(GC_LEASE_KEY.to_string(), Write::Bytes(ours.clone()))],
                removes: vec![],
            };
            if io.cas(cas).await? {
                return Ok(Some(ours));
            }
        } else {
            return Ok(raw);
        }
        raw = io.get_one(GC_LEASE_KEY).await?;
    }
    Ok(None)
}

/// A batch expecting `lease` beside its own expectations.
pub fn under_lease(lease: Option<Vec<u8>>, mut cas: Cas) -> Cas {
    cas.expect.insert(0, (GC_LEASE_KEY.to_string(), lease));
    cas
}

/// Land a batch unless a sweep began since `lease` was read: `Some(true)`
/// when it landed, `Some(false)` when one of its own expectations
/// failed, and `None` when the lease moved, so whatever the caller
/// checked before writing may no longer hold.
pub async fn try_land(
    io: &Io,
    lease: Option<Vec<u8>>,
    cas: Cas,
) -> Result<Option<bool>, HostFailed> {
    if io.cas(under_lease(lease.clone(), cas)).await? {
        return Ok(Some(true));
    }
    if io.get_one(GC_LEASE_KEY).await? != lease {
        return Ok(None);
    }
    Ok(Some(false))
}

/// Raise the store's version stamp to `version` if it is lower. Each
/// write expects the bytes it decided from, so two writers stamping
/// different versions can't leave the lower one last; a stamp only
/// rises, so this ends.
pub async fn stamp_version_at_least(io: &Io, version: i64) -> Result<(), HostFailed> {
    loop {
        let raw = io.get_one(STORAGE_VERSION_KEY).await?;
        match raw.as_deref().and_then(safe_loads) {
            Some(Value::Int(current)) if current >= version => return Ok(()),
            Some(Value::BigInt(digits)) if !digits.starts_with('-') => return Ok(()),
            _ => {}
        }
        let cas = Cas {
            expect: vec![(STORAGE_VERSION_KEY.to_string(), raw)],
            writes: vec![(
                STORAGE_VERSION_KEY.to_string(),
                Write::Bytes(dumps(&Value::Int(version))),
            )],
            removes: vec![],
        };
        if io.cas(cas).await? {
            return Ok(());
        }
    }
}
