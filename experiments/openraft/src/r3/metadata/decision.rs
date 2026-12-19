// SPDX-License-Identifier: Apache-2.0
//! Facts checked at one request's authorization and reply boundaries.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Leader {
    pub id: u64,
    pub term: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Position {
    pub term: u64,
    pub index: u64,
}

impl Leader {
    pub fn current(self, seen: Option<Self>) -> bool {
        seen == Some(self)
    }

    pub fn authorize(self, read: Option<Position>, seen: Option<Self>) -> Option<Position> {
        read.filter(|log| self.current(seen) && log.term == self.term)
    }

    pub fn finish<T>(self, seen: Option<Self>, reply: T) -> Option<T> {
        self.current(seen).then_some(reply)
    }
}

impl Position {
    pub fn reached(self, applied: Position) -> bool {
        applied.term == self.term && applied.index >= self.index
    }

    pub fn covered_by(self, applied: Position, same_members: bool) -> bool {
        same_members && self.reached(applied)
    }

    pub fn reported_by(self, applied: Position, start: u64, sent: u64, same_route: bool) -> bool {
        sent > start && same_route && self.reached(applied)
    }
}
