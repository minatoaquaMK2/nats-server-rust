// SPDX-License-Identifier: Apache-2.0
package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

func roster(leader, absent string) *nats.ClusterInfo {
	c := &nats.ClusterInfo{Name: group, Leader: leader}
	for _, n := range nodes {
		if n != leader {
			c.Replicas = append(c.Replicas, &nats.PeerInfo{Name: n, Current: n != absent})
		}
	}
	return c
}

func TestR3ReadinessAndFollowerSelection(t *testing.T) {
	for _, old := range nodes {
		picks := map[string]bool{}
		for i := 0; i < 2; i++ {
			keep, err := survivor(old, i)
			if err != nil || keep == old || picks[keep] {
				t.Fatalf("leader %s pick %d: %q %v", old, i, keep, err)
			}
			picks[keep] = true
		}
		for _, candidate := range nodes {
			c := roster(candidate, old)
			if settled(c, old) != (old != candidate) {
				t.Fatalf("old=%s candidate=%s", old, candidate)
			}
			if old != candidate && settled(c, "") {
				t.Fatal("accepted a missing follower after rejoin")
			}
		}
		c := roster(old, "")
		if !settled(c, "") || settled(c, old) {
			t.Fatal("wrong full membership")
		}
		c.Replicas[0].Offline = true
		if settled(c, "") {
			t.Fatal("offline replica was considered current")
		}
		c.Replicas[0] = c.Replicas[1]
		if settled(c, "") {
			t.Fatal("duplicate replica accepted")
		}
	}
	if _, err := survivor("", 0); err == nil {
		t.Fatal("selected follower without a leader")
	}
	if settled(nil, "") {
		t.Fatal("missing topology accepted")
	}
}

func exampleView(at [2]uint64) View {
	n := uint64(len(items))
	v := View{Stream: &nats.StreamInfo{
		Created: time.Unix(100, 0), Cluster: roster("A", ""),
		Config: nats.StreamConfig{Name: stream, Subjects: []string{subject}, Storage: nats.FileStorage, Replicas: 3},
		State:  nats.StreamState{FirstSeq: 1, LastSeq: n, Msgs: n, Consumers: 2},
	}}
	for i, x := range at {
		pos := nats.SequenceInfo{Stream: x, Consumer: x}
		v.Consumers[i] = &nats.ConsumerInfo{Stream: stream, Name: names[i], Created: time.Unix(101+int64(i), 0),
			Config:    nats.ConsumerConfig{Durable: names[i], Replicas: 3, AckPolicy: nats.AckExplicitPolicy, FilterSubject: subject},
			Delivered: pos, AckFloor: pos, NumPending: n - x, Cluster: roster(nodes[i+1], "")}
	}
	return v
}

func TestDurableIdentityAndIndependentLeaders(t *testing.T) {
	initial := exampleView([2]uint64{})
	if err := initial.check([2]uint64{}, nil); err != nil || !initial.ready("") {
		t.Fatal("independent leaders must be valid", err)
	}
	for w := uint64(0); w <= 5; w++ {
		for a := uint64(0); a <= 5; a++ {
			want := [2]uint64{w, a}
			v := exampleView(want)
			if err := v.check(want, &initial.State); err != nil {
				t.Fatal(err)
			}
			for i := range names {
				for _, change := range []func(*nats.ConsumerInfo){
					func(c *nats.ConsumerInfo) { c.Created = c.Created.Add(time.Nanosecond) },
					func(c *nats.ConsumerInfo) { c.Delivered.Stream++ },
					func(c *nats.ConsumerInfo) { c.Delivered.Consumer++ },
					func(c *nats.ConsumerInfo) { c.AckFloor.Stream++ },
					func(c *nats.ConsumerInfo) { c.AckFloor.Consumer++ },
					func(c *nats.ConsumerInfo) { c.NumPending++ },
					func(c *nats.ConsumerInfo) { c.NumAckPending++ },
					func(c *nats.ConsumerInfo) { c.NumRedelivered++ },
					func(c *nats.ConsumerInfo) { c.Config.Replicas = 1 },
				} {
					bad := exampleView(want)
					change(bad.Consumers[i])
					if bad.check(want, &initial.State) == nil {
						t.Fatalf("missed %s position or identity change at %v", names[i], want)
					}
				}
			}
		}
	}
}

func TestConnectionMustSurvive(t *testing.T) {
	initial := Connection{Server: "A", ID: "node", CID: 8, Local: "127.0.0.1:44001", Remote: "127.0.0.1:44002"}
	if err := initial.check(initial); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*Connection){
		func(c *Connection) { c.Server = "B" }, func(c *Connection) { c.ID += "2" }, func(c *Connection) { c.CID++ },
		func(c *Connection) { c.Local += "1" }, func(c *Connection) { c.Remote += "1" },
		func(c *Connection) { c.Reconnects++ }, func(c *Connection) { c.Disconnects++ },
		func(c *Connection) { c.Reconnected++ }, func(c *Connection) { c.Closed++ }, func(c *Connection) { c.AsyncErrors++ },
	} {
		c := initial
		change(&c)
		if c.check(initial) == nil {
			t.Fatalf("missed connection change: %+v", c)
		}
	}
}

func TestContinuationDelivery(t *testing.T) {
	start, steps, err := plan("resume")
	if err != nil || start != [2]uint64{2, 1} || len(steps) != 2 {
		t.Fatal("unexpected start")
	}
	for _, s := range steps {
		meta := nats.MsgMetadata{Consumer: names[s.Reader], Stream: stream, NumDelivered: 1,
			NumPending: uint64(len(items)) - s.Next, Sequence: nats.SequencePair{Consumer: s.Next, Stream: s.Next}}
		body := []byte(items[s.Next-1])
		if err := delivery(&meta, subject, body, s); err != nil {
			t.Fatal(err)
		}
		for _, change := range []func(*nats.MsgMetadata){
			func(m *nats.MsgMetadata) { m.Consumer = names[1-s.Reader] }, func(m *nats.MsgMetadata) { m.NumDelivered++ },
			func(m *nats.MsgMetadata) { m.Sequence.Consumer-- }, func(m *nats.MsgMetadata) { m.Sequence.Stream-- },
			func(m *nats.MsgMetadata) { m.NumPending++ },
		} {
			wrong := meta
			change(&wrong)
			if delivery(&wrong, subject, body, s) == nil {
				t.Fatal("missed wrong consumer, replay or sequence")
			}
		}
		if delivery(&meta, subject, []byte("other"), s) == nil {
			t.Fatal("missed changed body")
		}
	}
}

func TestTransitionReadChecksAllReturnedData(t *testing.T) {
	want := [2]uint64{2, 1}
	initial := exampleView(want)
	if err := initial.check(want, nil); err != nil {
		t.Fatal(err)
	}
	v := exampleView(want)
	v.Consumers[1] = nil
	if err := v.validate(want, &initial.State, true); err != nil {
		t.Fatal(err)
	}
	if err := v.check(want, &initial.State); err == nil {
		t.Fatal("partial result scored as a completed read")
	}
	v.Consumers[0].AckFloor.Stream--
	if err := v.validate(want, &initial.State, true); err == nil {
		t.Fatal("discarded a regressed ACK floor during convergence")
	}
	v.Consumers[0] = nil
	v.Stream.Created = v.Stream.Created.Add(time.Second)
	if err := v.validate(want, &initial.State, true); err == nil {
		t.Fatal("discarded a changed stream during convergence")
	}
	if !transient(&nats.APIError{Code: 503}) || transient(&nats.APIError{Code: 404}) {
		t.Fatal("read retry classification")
	}
}

func TestSDKInfoDeadline(t *testing.T) {
	// In nats.go v1.55.0, getJSContextOpts turns MaxWait into a context
	// deadline. RequestWithContext can therefore return ctx.Err() directly.
	for _, err := range []error{context.DeadlineExceeded, fmt.Errorf("stream info: %w", context.DeadlineExceeded), nats.ErrTimeout} {
		if !transient(err) {
			t.Fatalf("unrecognized information deadline: %v", err)
		}
	}
	for _, err := range []error{context.Canceled, nats.ErrDisconnected, nats.ErrConnectionClosed, nats.ErrStreamNotFound, fmt.Errorf("context deadline exceeded")} {
		if transient(err) {
			t.Fatalf("not a transient read deadline: %v", err)
		}
	}
}

func TestRecheckOnlyInformationDuringTransition(t *testing.T) {
	for _, name := range []string{"elected", "joined", "returned", "disk"} {
		if !resampleInfo(name, context.DeadlineExceeded) || resampleInfo(name, context.Canceled) ||
			resampleInfo(name, nats.ErrDisconnected) || resampleInfo(name, nats.ErrConsumerNotFound) {
			t.Fatalf("%s: wrong treatment of a read error", name)
		}
	}
	for _, name := range []string{"initial", "setup", "before", "WORK-2", "AUDIT-2", "final", "AckSync", "Fetch"} {
		if resampleInfo(name, context.DeadlineExceeded) || resampleInfo(name, &nats.APIError{Code: 503}) {
			t.Fatalf("unexpected retry for %s", name)
		}
	}
}
