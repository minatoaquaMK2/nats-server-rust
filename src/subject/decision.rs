// SPDX-License-Identifier: Apache-2.0
//! The scalar decision for one token of a validated NATS subscription.

pub const REJECT: u8 = 0;
pub const ADVANCE: u8 = 1;
pub const ACCEPT_TAIL: u8 = 2;

/// Return 0 to reject, 1 to consume one token, or 2 to consume the remainder.
///
/// The caller supplies whether a subject token is present, whether the filter
/// token is the terminal > wildcard, whether it is *, and whether the subject
/// and filter tokens compare equal. No subject token rejects even terminal >.
#[inline]
pub fn wildcard_step(present: bool, tail: bool, star: bool, equal: bool) -> u8 {
    if !present {
        REJECT
    } else if tail {
        ACCEPT_TAIL
    } else if star || equal {
        ADVANCE
    } else {
        REJECT
    }
}
