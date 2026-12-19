// SPDX-License-Identifier: Apache-2.0
package main

import "testing"

// This checks the test plan only. It never supplies a broker or claims a client pass.
func TestPlanContinuity(t *testing.T) {
	var at [2]uint64
	for _, phase := range []string{"before", "resume"} {
		before, steps, err := plan(phase)
		if err != nil || before != at {
			t.Fatalf("discontinuous %s %v %v", phase, at, err)
		}
		var seen [2]bool
		for _, step := range steps {
			seen[step.Reader] = true
			at[step.Reader]++
			if step.Next != at[step.Reader] || step.After != at || step.Next > uint64(len(items)) {
				t.Fatalf("inconsistent %s step %+v", phase, step)
			}
		}
		if !seen[0] || !seen[1] || at[0] == at[1] {
			t.Fatal("the plan must distinguish both readers")
		}
	}
	if at != [2]uint64{3, 2} {
		t.Fatal(at)
	}
}
