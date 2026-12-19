// SPDX-License-Identifier: Apache-2.0
//! Added only to a temporary, instrumented copy of nats-rust-routes.
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

static NEXT: OnceLock<AtomicU64> = OnceLock::new();

// The one uprobe target has a fixed C ABI and accepts only three numbers.
// No key, frame, address, payload, digest or signature crosses this interface.
// SAFETY: this unique symbol is emitted once in the diagnostic executable.
#[unsafe(no_mangle)]
#[inline(never)]
pub extern "C" fn nats_r3_diagnostic_span(stage: u64, ticket: u64, end: u64) {
    std::hint::black_box((stage, ticket, end));
}

pub struct Span {
    kind: u64,
    ticket: u64,
    wall: u128,
    start: Instant,
}

impl Span {
    pub fn start(kind: u64) -> Self {
        // Start at a random 48-bit offset to distinguish captures after PID
        // reuse and leave room for exact JSON numbers in browser tooling.
        let next = NEXT.get_or_init(|| AtomicU64::new((rand::random::<u64>() >> 16) + 1));
        let ticket = next.fetch_add(1, Ordering::Relaxed);
        nats_r3_diagnostic_span(kind, ticket, 0);
        let wall = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        Self {
            kind,
            ticket,
            wall,
            start: Instant::now(),
        }
    }

    pub fn finish(self) {
        self.end().report()
    }

    pub fn end(self) -> Cost {
        let elapsed = self.start.elapsed().as_nanos();
        nats_r3_diagnostic_span(self.kind, self.ticket, 1);
        Cost {
            span: self,
            elapsed,
        }
    }
}

pub struct Cost {
    span: Span,
    elapsed: u128,
}

impl Cost {
    fn report(&self) {
        let s = &self.span;
        eprintln!(
            "R3COST {} {} {} {} {}",
            std::process::id(),
            s.ticket,
            s.kind,
            s.wall,
            self.elapsed
        );
    }
}

// Decode only the numeric transaction selector of the already authenticated
// control packet. This records no client values or protocol contents.
pub fn link(data: &[u8], serial: u64, hash: Cost, signature: Cost) {
    let (side, rest) = match data.strip_prefix(b"{\"Request\":[") {
        Some(x) => ("request", x),
        None => (
            "response",
            data.strip_prefix(b"{\"Response\":[").expect("response"),
        ),
    };
    let n = rest.iter().position(|b| *b == b',').expect("RPC number");
    let id: u64 = std::str::from_utf8(&rest[..n]).unwrap().parse().unwrap();
    hash.report();
    signature.report();
    eprintln!(
        "R3LINK {} {} {} {} {} {} {}",
        std::process::id(),
        hash.span.ticket,
        signature.span.ticket,
        serial,
        side,
        id,
        data.len()
    );
}
