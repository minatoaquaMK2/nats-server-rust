// SPDX-License-Identifier: Apache-2.0
// Built with an unmodified copy of ../go-r3-client/positions.go.
package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go"
)

const group = "triple"

var nodes = [3]string{"A", "B", "C"}

// A current member other than the stream leader is chosen once. The
// consumer leaders are independent on the reference server.
func survivor(leader string, pick int) (string, error) {
	var choices []string
	for _, name := range nodes {
		if name != leader {
			choices = append(choices, name)
		}
	}
	if len(choices) != 2 || pick < 0 || pick >= 2 {
		return "", fmt.Errorf("invalid leader %q or follower choice %d", leader, pick)
	}
	return choices[pick], nil
}

type Connection struct {
	Server, ID, Local, Remote                     string
	CID, Reconnects                               uint64
	Disconnects, Reconnected, Closed, AsyncErrors int64
}

func (c Connection) check(want Connection) error {
	if c.Server == "" || c.ID == "" || c.Local == "" || c.Remote == "" || c.CID == 0 ||
		c.Reconnects != 0 || c.Disconnects != 0 || c.Reconnected != 0 || c.Closed != 0 || c.AsyncErrors != 0 {
		return fmt.Errorf("connection interrupted or unidentified: %+v", c)
	}
	if want != (Connection{}) && c != want {
		return fmt.Errorf("retained connection changed from %+v to %+v", want, c)
	}
	return nil
}

type View struct {
	State     Snapshot
	Stream    *nats.StreamInfo
	Consumers [2]*nats.ConsumerInfo
}

func (v *View) check(want [2]uint64, first *Snapshot) error {
	return v.validate(want, first, false)
}

// A later ConsumerInfo may be unavailable. Never discard a position or an
// identity that the server did return earlier in that same read sequence.
func (v *View) validate(want [2]uint64, first *Snapshot, partial bool) error {
	s := v.Stream
	if partial && s == nil {
		return nil
	}
	if s == nil || s.Config.Name != stream || s.Config.Replicas != 3 ||
		len(s.Config.Subjects) != 1 || s.Config.Subjects[0] != subject ||
		s.Config.Storage != nats.FileStorage || s.Created.IsZero() ||
		s.State.Msgs != uint64(len(items)) || s.State.FirstSeq != 1 ||
		s.State.LastSeq != uint64(len(items)) || s.State.Consumers != len(names) {
		return fmt.Errorf("stream config or sequence range changed: %+v", s)
	}
	v.State.StreamCreated = s.Created.UTC().Format(time.RFC3339Nano)
	if first != nil && first.StreamCreated != v.State.StreamCreated {
		return fmt.Errorf("stream was replaced: %+v vs %+v", *first, v.State)
	}
	for i, c := range v.Consumers {
		if partial && c == nil {
			return nil
		}
		if c == nil || c.Name != names[i] || c.Stream != stream || c.Config.Durable != names[i] ||
			c.Config.FilterSubject != subject || c.Config.Replicas != 3 || c.Created.IsZero() ||
			c.Config.AckPolicy != nats.AckExplicitPolicy || c.Config.DeliverSubject != "" ||
			c.NumRedelivered != 0 {
			return fmt.Errorf("consumer config or delivery attempt changed: %+v", c)
		}
		v.State.Created[i] = c.Created.UTC().Format(time.RFC3339Nano)
		v.State.Positions[i] = Position{c.Delivered.Consumer, c.Delivered.Stream,
			c.AckFloor.Consumer, c.AckFloor.Stream, c.NumPending, c.NumAckPending}
		if first != nil && first.Created[i] != v.State.Created[i] {
			return fmt.Errorf("%s was replaced: %+v vs %+v", names[i], *first, v.State)
		}
		if partial {
			n := want[i]
			if v.State.Positions[i] != (Position{n, n, n, n, uint64(len(items)) - n, 0}) {
				return fmt.Errorf("partial %s position changed: %+v", names[i], v.State.Positions[i])
			}
		}
	}
	return v.State.check(want)
}

// A successful state observation is always checked before testing readiness.
// Only replication/leadership may still be converging.
func settled(c *nats.ClusterInfo, stopped string) bool {
	if c == nil || c.Name != group || len(c.Replicas) != 2 || c.Leader == "" || c.Leader == stopped {
		return false
	}
	seen := map[string]bool{c.Leader: true}
	for _, peer := range c.Replicas {
		if peer == nil || seen[peer.Name] || (peer.Current && !peer.Offline) != (peer.Name != stopped) {
			return false
		}
		seen[peer.Name] = true
	}
	return seen["A"] && seen["B"] && seen["C"]
}

func (v *View) ready(stopped string) bool {
	return settled(v.Stream.Cluster, stopped) && settled(v.Consumers[0].Cluster, stopped) &&
		settled(v.Consumers[1].Cluster, stopped)
}

func transient(err error) bool {
	var api *nats.APIError
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, nats.ErrTimeout) || errors.Is(err, nats.ErrNoResponders) ||
		errors.Is(err, nats.ErrJetStreamNotEnabled) || (errors.As(err, &api) && api.Code == 503)
}

func resampleInfo(stage string, err error) bool {
	switch stage {
	case "elected", "joined", "returned", "disk":
		return transient(err)
	default:
		return false
	}
}

func delivery(m *nats.MsgMetadata, gotSubject string, body []byte, step Step) error {
	if m == nil || gotSubject != subject || string(body) != items[step.Next-1] ||
		m.Stream != stream || m.Consumer != names[step.Reader] || m.Sequence.Stream != step.Next ||
		m.Sequence.Consumer != step.Next || m.NumDelivered != 1 || m.NumPending != uint64(len(items))-step.Next {
		return fmt.Errorf("wrong delivery, expected %+v, got %+v %s %q", step, m, gotSubject, body)
	}
	return nil
}
