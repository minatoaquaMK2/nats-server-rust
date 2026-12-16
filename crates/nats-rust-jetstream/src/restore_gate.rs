// SPDX-License-Identifier: Apache-2.0
//! Scalar decision for the production transition from validation to commit.

pub(crate) const MIN_RESTORE_BYTES: u64 = 8;
pub(crate) const MAX_RESTORE_BYTES: u64 = 16_777_216;

pub fn may_commit_restore(validated: bool, destination_clear: bool, received: u64) -> bool {
    (validated & destination_clear)
        & ((received >= MIN_RESTORE_BYTES) & (received <= MAX_RESTORE_BYTES))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validation_destination_and_size_are_all_required() {
        for validated in [false, true] {
            for clear in [false, true] {
                for bytes in [0, 7, 8, 9, 16_777_215, 16_777_216, 16_777_217, u64::MAX] {
                    assert_eq!(
                        may_commit_restore(validated, clear, bytes),
                        validated && clear && (8..=16_777_216).contains(&bytes)
                    );
                }
            }
        }
    }
}
