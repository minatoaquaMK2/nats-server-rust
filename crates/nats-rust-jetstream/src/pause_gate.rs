// SPDX-License-Identifier: Apache-2.0
//! Pure eligibility decision for data only; status and heartbeat are separate.
#[inline]
pub(crate) fn may_emit_data(paused: bool, flow_stalled: bool) -> bool {
    !paused && !flow_stalled
}
