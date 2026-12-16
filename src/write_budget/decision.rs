// SPDX-License-Identifier: Apache-2.0
//! Pure CLIENT policy at the deadline boundary. Progress is per attempt.
#[inline]
pub fn retry_after_deadline(retry_configured: bool, progressed: bool) -> bool {
    retry_configured && progressed
}
