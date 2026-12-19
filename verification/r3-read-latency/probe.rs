// SPDX-License-Identifier: Apache-2.0
// Compiled alongside the actual metadata/decision.rs in a throwaway directory.
mod decision;
use decision::{Leader, Position};

fn row(group: &str, case: &str, answer: bool) {
    println!("{group} {case} {answer}");
}

fn main() {
    let leader = Leader { id: 2, term: 4 };
    let epoch = Some(leader);
    let at = |term, index| Position { term, index };
    let floor = at(4, 9);
    let other = Some(Leader { id: 3, ..leader });
    let later = Some(Leader { term: 5, ..leader });
    for (case, view) in [
        ("Stable", epoch),
        ("Changed", other),
        ("Later", later),
        ("Lost", None),
    ] {
        row("Current", case, leader.finish(view, ()).is_some());
    }
    for (case, grant, seen) in [
        ("Fresh", Some(floor), epoch),
        ("Missing", None, epoch),
        ("Old", Some(at(3, 9)), epoch),
        ("Changed", Some(floor), other),
        ("Later", Some(floor), later),
        ("Lost", Some(floor), None),
    ] {
        row("Grant", case, leader.authorize(grant, seen).is_some());
    }
    for (case, image, roster) in [
        ("Exact", floor, true),
        ("Advanced", at(4, 10), true),
        ("Behind", at(4, 8), true),
        ("OtherTerm", at(5, 10), true),
        ("WrongVoters", floor, false),
    ] {
        row("Capture", case, floor.covered_by(image, roster));
    }
    for (group, through) in [("Exact", floor), ("Advanced", at(4, 10))] {
        for (case, peer, sent, same) in [
            ("Fresh", through, 21, true),
            ("Ahead", at(4, 11), 21, true),
            ("Floor", floor, 21, true),
            ("Behind", at(4, 8), 21, true),
            ("OtherTerm", at(3, 12), 21, true),
            ("Earlier", through, 19, true),
            ("Outstanding", through, 20, true),
            ("Replaced", through, 21, false),
        ] {
            row(group, case, through.reported_by(peer, 20, sent, same));
        }
    }
}
