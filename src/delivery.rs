// SPDX-License-Identifier: Apache-2.0
//! Subscription lifetime decision. The same numeric limit zero has different
//! meanings at the two NATS boundaries: UNSUB with no maximum removes it now;
//! a plain SUB starts with an unlimited maximum. A positive maximum always
//! counts all deliveries since SUB, not deliveries since the latest UNSUB.
#[inline]
pub fn keep_subscription(delivered: u64, maximum: u64, unsub: bool) -> bool {
    if maximum == 0 {
        !unsub
    } else {
        delivered < maximum
    }
}
