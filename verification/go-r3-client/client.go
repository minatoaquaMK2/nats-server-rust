// SPDX-License-Identifier: Apache-2.0
// The driver runs one phase per process. All JetStream requests, pull inboxes
// and confirmations are produced by nats.go using its public API.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/nats-io/nats.go"
)

const bound = 8 * time.Second

func inspect(js nats.JetStreamContext, want [2]uint64) (Snapshot, error) {
	var got Snapshot
	info, err := js.StreamInfo(stream)
	if err != nil {
		return got, err
	}
	if info.Config.Name != stream || info.Config.Replicas != 3 || info.Config.Storage != nats.FileStorage ||
		info.Created.IsZero() || info.State.Msgs != uint64(len(items)) || info.State.LastSeq != uint64(len(items)) ||
		info.State.Consumers != len(names) {
		return got, fmt.Errorf("unexpected stream config or state %+v %+v", info.Config, info.State)
	}
	got.StreamCreated = info.Created.UTC().Format(time.RFC3339Nano)
	for i, name := range names {
		c, err := js.ConsumerInfo(stream, name)
		if err != nil {
			return got, err
		}
		if c.Name != name || c.Stream != stream || c.Created.IsZero() || c.Config.Durable != name ||
			c.Config.Replicas != 3 || c.Config.AckPolicy != nats.AckExplicitPolicy || c.Config.DeliverSubject != "" {
			return got, fmt.Errorf("unexpected durable %s %+v", name, c.Config)
		}
		got.Created[i] = c.Created.UTC().Format(time.RFC3339Nano)
		got.Positions[i] = Position{c.Delivered.Consumer, c.Delivered.Stream, c.AckFloor.Consumer, c.AckFloor.Stream, c.NumPending, c.NumAckPending}
	}
	return got, got.check(want)
}

func run(port int, phase string, file string) error {
	start, steps, err := plan(phase)
	if err != nil {
		return err
	}
	if port < 1 || port > 65535 || file == "" {
		return fmt.Errorf("port and state file required")
	}
	nc, err := nats.Connect(fmt.Sprintf("nats://127.0.0.1:%d", port), nats.NoReconnect(), nats.Timeout(bound))
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := nc.JetStream(nats.MaxWait(bound))
	if err != nil {
		return err
	}
	trace := json.NewEncoder(os.Stdout)
	if phase == "before" {
		if _, err := js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{subject},
			Storage: nats.FileStorage, Replicas: 3}); err != nil {
			return fmt.Errorf("add stream: %w", err)
		}
		for _, name := range names {
			if _, err := js.AddConsumer(stream, &nats.ConsumerConfig{Durable: name, FilterSubject: subject,
				AckPolicy: nats.AckExplicitPolicy, Replicas: 3}); err != nil {
				return fmt.Errorf("add %s: %w", name, err)
			}
		}
		for i, p := range items {
			a, err := js.Publish(subject, []byte(p))
			if err != nil {
				return fmt.Errorf("publish %d: %w", i+1, err)
			}
			if a.Stream != stream || a.Sequence != uint64(i+1) || a.Duplicate {
				return fmt.Errorf("unexpected PubAck %+v", a)
			}
			if err := trace.Encode(map[string]any{"published": a.Sequence, "body": p}); err != nil {
				return err
			}
		}
	}
	var pulls [2]*nats.Subscription
	for i, name := range names {
		pulls[i], err = js.PullSubscribe(subject, name, nats.Bind(stream, name))
		if err != nil {
			return fmt.Errorf("bind %s: %w", name, err)
		}
	}
	state, err := inspect(js, start)
	if err != nil {
		return fmt.Errorf("inspect after binding: %w", err)
	}
	if phase == "resume" {
		var prior Snapshot
		b, err := os.ReadFile(file)
		if err != nil {
			return err
		}
		if err = json.Unmarshal(b, &prior); err != nil {
			return err
		}
		if state != prior {
			return fmt.Errorf("cold restart changed identity or positions: %+v => %+v", prior, state)
		}
	}
	if err := trace.Encode(map[string]any{"phase": phase, "bound": state}); err != nil {
		return err
	}
	for _, s := range steps {
		msgs, err := pulls[s.Reader].Fetch(1, nats.MaxWait(bound))
		if err != nil {
			return fmt.Errorf("fetch %s: %w", names[s.Reader], err)
		}
		if len(msgs) != 1 {
			return fmt.Errorf("wanted one message, received %d", len(msgs))
		}
		msg := msgs[0]
		m, err := msg.Metadata()
		if err != nil {
			return err
		}
		if msg.Subject != subject || string(msg.Data) != items[s.Next-1] || m.Stream != stream ||
			m.Consumer != names[s.Reader] || m.Sequence.Stream != s.Next || m.Sequence.Consumer != s.Next ||
			m.NumDelivered != 1 {
			return fmt.Errorf("unexpected %s delivery %+v", names[s.Reader], m)
		}
		if err = msg.AckSync(); err != nil {
			return fmt.Errorf("ack %s: %w", names[s.Reader], err)
		}
		next, err := inspect(js, s.After)
		if err != nil {
			return fmt.Errorf("inspect after %s ack %d: %w", names[s.Reader], s.Next, err)
		}
		if next.Created != state.Created || next.StreamCreated != state.StreamCreated {
			return fmt.Errorf("durable or stream was replaced")
		}
		state = next
		if err := trace.Encode(map[string]any{"acked": s.Next, "reader": names[s.Reader], "body": string(msg.Data), "snapshot": state}); err != nil {
			return err
		}
	}
	if err := nc.FlushTimeout(bound); err != nil {
		return err
	}
	if phase == "before" {
		f, err := os.OpenFile(file, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		defer f.Close()
		if err := json.NewEncoder(f).Encode(state); err != nil {
			return err
		}
		return f.Sync()
	}
	return nil
}

func main() {
	port := flag.Int("port", 0, "local test cluster client port")
	phase := flag.String("phase", "", "before or resume")
	file := flag.String("state", "", "temporary receipt path")
	flag.Parse()
	if err := run(*port, *phase, *file); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
