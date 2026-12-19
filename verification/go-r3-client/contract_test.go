// SPDX-License-Identifier: Apache-2.0
package main

import "testing"

// Exercise the predicate used by inspect, including asymmetric and empty
// backlogs. Only change an in-memory observation. No requests are sent here.
func TestCheckedPositions(t *testing.T) {
	count := uint64(len(items))
	for w := uint64(0); w <= count; w++ {
		for a := uint64(0); a <= count; a++ {
			want := [2]uint64{w, a}
			state := Snapshot{StreamCreated: "s", Created: [2]string{"w", "a"}}
			for i, n := range want {
				state.Positions[i] = Position{
					DeliveredConsumer: n, DeliveredStream: n,
					AckConsumer: n, AckStream: n, Pending: count - n,
				}
			}
			if err := state.check(want); err != nil {
				t.Fatalf("valid %+v: %v", want, err)
			}
			for i := range names {
				for _, change := range []func(*Position){
					func(p *Position) { p.DeliveredConsumer++ },
					func(p *Position) { p.DeliveredStream++ },
					func(p *Position) { p.AckConsumer++ },
					func(p *Position) { p.AckStream++ },
					func(p *Position) { p.Pending++ },
					func(p *Position) { p.Outstanding++ },
				} {
					wrong := state
					change(&wrong.Positions[i])
					if wrong.check(want) == nil {
						t.Fatalf("accepted %s position %+v, expected %+v", names[i], wrong, want)
					}
				}
				lost := state
				lost.Created[i] = ""
				if lost.check(want) == nil {
					t.Fatalf("missing %s creation time", names[i])
				}
			}
			if w != a && state.check([2]uint64{a, w}) == nil {
				t.Fatalf("swapped consumers at %v", want)
			}
			state.StreamCreated = ""
			if state.check(want) == nil {
				t.Fatal("missing stream creation time")
			}
		}
	}
}
