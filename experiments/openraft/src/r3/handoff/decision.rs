// SPDX-License-Identifier: Apache-2.0
//! Decisions at the three asynchronous boundaries of one SIGTERM handoff.
//! A stamp comes from one metrics snapshot with a committed vote, matching
//! effective and committed rosters and a current-term applied log entry.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Stamp {
    pub leader: u64,
    pub term: u64,
    pub index: u64,
}

/// A waiting proposal still has to pass its ordinary quorum checks.
pub fn resume_after(old_term: u64, now: Option<Stamp>) -> bool {
    now.is_some_and(|v| v.term > old_term)
}

pub fn survivors_ready(read_index: bool, other_applied: bool, same_leader: bool) -> bool {
    read_index && other_applied && same_leader
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Plan {
    pub old: Stamp,
    pub target: u64,
}

impl Plan {
    pub fn select(
        local: u64,
        old: Stamp,
        peers: [u64; 2],
        applied: [bool; 2],
        now: Option<Stamp>,
    ) -> Option<Self> {
        // After our exit both other voters have to be able to serve together.
        if local != old.leader || now != Some(old) || !applied[0] || !applied[1] {
            return None;
        }
        let [a, b] = peers;
        if a == b || a == local || b == local {
            return None;
        }
        Some(Self { old, target: a })
    }

    pub fn elected(self, view: Stamp) -> bool {
        view.leader == self.target && view.term > self.old.term && view.index > self.old.index
    }

    pub fn confirmed(self, elected: Stamp, ready: bool, now: Option<Stamp>) -> bool {
        ready
            && self.elected(elected)
            && now.is_some_and(|v| {
                v.leader == elected.leader && v.term == elected.term && v.index >= elected.index
            })
    }
}
