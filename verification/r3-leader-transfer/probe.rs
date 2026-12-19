// SPDX-License-Identifier: Apache-2.0
// Compiled in a temporary directory with the checkout's actual decision.rs
// and both timeout declarations copied from the CLI.
mod decision;
use decision::{resume_after, survivors_ready, Plan, Stamp};
use std::time::Duration;
include!("timeouts.rs");

const OLD: Stamp = Stamp {
    leader: 1,
    term: 7,
    index: 20,
};
const NEW: Stamp = Stamp {
    leader: 2,
    term: 8,
    index: 21,
};

fn main() {
    println!("Limits Transfer {}", TRANSFER_TIMEOUT.as_secs());
    println!("Limits Stop {}", REPLICA_STOP_TIMEOUT.as_secs());
    let both = [true; 2];
    let peers = [2, 3];
    let same = Some(OLD);
    for (case, local, ids, applied, now) in [
        ("Both", 1, peers, both, same),
        ("NoTarget", 1, peers, [false, true], same),
        ("NoOther", 1, peers, [true, false], same),
        ("Neither", 1, peers, [false; 2], same),
        ("Follower", 2, [1, 3], both, same),
        ("Duplicate", 1, [2, 2], both, same),
        ("Local", 1, [2, 1], both, same),
        ("Gone", 1, peers, both, None),
        (
            "AnotherTerm",
            1,
            peers,
            both,
            Some(Stamp { term: 8, ..OLD }),
        ),
        ("Advanced", 1, peers, both, Some(Stamp { index: 21, ..OLD })),
        ("Replaced", 1, peers, both, Some(NEW)),
    ] {
        let result = Plan::select(local, OLD, ids, applied, now);
        println!("Select {case} {}", result.map_or(0, |p| p.target));
    }

    let p = Plan::select(1, OLD, peers, both, same).expect("ordinary selection");
    for (case, view) in [
        ("Elected", NEW),
        ("Wrong", Stamp { leader: 3, ..NEW }),
        (
            "SameTerm",
            Stamp {
                term: OLD.term,
                ..NEW
            },
        ),
        (
            "SameEntry",
            Stamp {
                index: OLD.index,
                ..NEW
            },
        ),
        (
            "PriorEntry",
            Stamp {
                index: OLD.index - 1,
                ..NEW
            },
        ),
        ("Previous", OLD),
    ] {
        println!("Election {case} {}", p.elected(view));
    }

    for i in 0..8 {
        let accepted = survivors_ready(i & 1 != 0, i & 2 != 0, i & 4 != 0);
        println!("Survivors Proof{i} {accepted}");
    }

    for (case, now) in [
        ("Current", Some(NEW)),
        ("Further", Some(Stamp { index: 22, ..NEW })),
        ("Missing", None),
        ("Lost", Some(Stamp { leader: 3, ..NEW })),
        ("ChangedTerm", Some(Stamp { term: 9, ..NEW })),
        ("Rewind", Some(Stamp { index: 20, ..NEW })),
    ] {
        for ready in [true, false] {
            let reply = if ready { "Yes" } else { "No" };
            println!("Confirm {reply}{case} {}", p.confirmed(NEW, ready, now));
        }
    }

    for (case, now) in [
        ("Fresh", Some(NEW)),
        (
            "Later",
            Some(Stamp {
                term: 9,
                leader: 3,
                ..NEW
            }),
        ),
        ("Unknown", None),
        ("Same", Some(OLD)),
        ("Earlier", Some(Stamp { term: 6, ..OLD })),
    ] {
        println!("Resume {case} {}", resume_after(OLD.term, now));
    }
}
