// SPDX-License-Identifier: Apache-2.0
//! Scalar publish precondition and candidate sequence, isolated for equivalence
//! checking. An unchanged value means rejection. No storage, parsing, dedup,
//! retention or acknowledgments are modeled by this function.
pub fn sequence_step(current: u64, has_expected: bool, expected: u64) -> u64 {
    if has_expected && expected != current {
        return current;
    }
    if current == 18_446_744_073_709_551_615 {
        return current;
    }
    current + 1
}
