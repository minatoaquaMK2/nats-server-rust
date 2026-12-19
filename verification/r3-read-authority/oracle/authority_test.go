// SPDX-License-Identifier: Apache-2.0
// Compiled by go test -overlay into the pinned oracle package only.
package server

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestR3ReadAuthority(t *testing.T) {
	const horizon = 10 * time.Second
	if lostQuorumInterval != horizon || lostQuorumCheck != horizon {
		t.Fatalf("unexpected timers %s, %s", lostQuorumInterval, lostQuorumCheck)
	}

	t.Run("ContactAndDeferrals", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			n := &raft{
				id: "A", csz: 3, qn: 2,
				peers: map[string]*lps{"A": {}, "B": {ts: start}, "C": {}},
				resp:  &ipQueue[*appendEntryResponse]{},
			}
			check := func(label string, wantLost bool) {
				t.Helper()
				got := n.lostQuorum()
				t.Logf("%s elapsed=%v lost=%t", label, time.Since(start), got)
				if got != wantLost {
					t.Fatalf("%s want lost=%t", label, wantLost)
				}
			}
			time.Sleep(horizon - 1)
			check("self plus B", false)
			time.Sleep(1)
			check("contact at exact cutoff", true)
			n.resp.elts = []*appendEntryResponse{{}}
			check("response pending", false)
			n.resp.elts = nil
			check("queue drained", true)
			n.lsut = time.Now()
			time.Sleep(horizon - 1)
			check("scale grace", false)
			time.Sleep(1)
			check("scale at exact cutoff", true)
			if err := n.trackPeer("C"); err != nil {
				t.Fatal(err)
			}
			check("C contact without any change to commit", false)
			if n.commit != 0 {
				t.Fatal("contact changed the commit index")
			}
		})
	})

	t.Run("ProcessedLeader", func(t *testing.T) {
		n := &raft{id: "A", term: 1, aflr: 4, commit: 4, pindex: 4, leadc: make(chan leadChange, 1)}
		n.state.Store(int32(Leader))
		n.Processed(3, 3)
		if n.Leader() {
			t.Fatal("published leadership before initial entry")
		}
		n.Processed(4, 3)
		if !n.Leader() || n.LeaderSince() == nil || n.applied != 3 {
			t.Fatal("processed threshold no longer publishes leadership")
		}
		n = &raft{id: "A", term: 1, aflr: 4, commit: 4, pindex: 4, leadc: make(chan leadChange, 1)}
		n.state.Store(int32(Follower))
		n.Processed(4, 4)
		if n.Leader() {
			t.Fatal("late processing revived a follower")
		}
	})

	t.Run("LeaderlessIsSeparate", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			n := &raft{id: "A", created: time.Now()}
			js := &jetStream{started: time.Now(), cluster: &jetStreamCluster{meta: n}}
			g := &raftGroup{Peers: []string{"A", "B", "C"}, node: n}
			n.pleader.Store(true)
			time.Sleep(horizon)
			if js.isGroupLeaderless(g) || js.isLeaderless() {
				t.Fatal("strict > at startup")
			}
			time.Sleep(1)
			if !js.isGroupLeaderless(g) || !js.isLeaderless() {
				t.Fatal("leaderless group missed")
			}
			n.hasleader.Store(true)
			if js.isGroupLeaderless(g) || js.isLeaderless() || n.Leader() {
				t.Fatal("knowing a leader does not make this node leader")
			}
			n.hasleader.Store(false)
			g.Peers = []string{"B", "C", "D"}
			if js.isGroupLeaderless(g) {
				t.Fatal("non-member declared leaderless")
			}
		})
	})
}
