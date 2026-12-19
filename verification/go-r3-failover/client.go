// SPDX-License-Identifier: Apache-2.0
// Only ordinary nats.go calls touch the brokers. Standard input synchronizes
// process changes with the local test driver. It never contains NATS traffic.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
)

const bound = 8 * time.Second

var (
	out      = json.NewEncoder(os.Stdout)
	commands = bufio.NewScanner(os.Stdin)
)

func emit(kind string, fields map[string]any) {
	fields["event"], fields["at"] = kind, time.Now().UTC()
	if err := out.Encode(fields); err != nil {
		panic(err)
	}
}

type session struct {
	nc                                            *nats.Conn
	js                                            nats.JetStreamContext
	identity                                      Connection
	disconnects, reconnected, closed, asyncErrors atomic.Int64
}

func dial(name, addr, role string) (*session, error) {
	s := &session{}
	nc, err := nats.Connect("nats://"+addr, nats.Name("dual-"+role), nats.NoReconnect(), nats.Timeout(bound),
		nats.DisconnectErrHandler(func(*nats.Conn, error) { s.disconnects.Add(1) }),
		nats.ReconnectHandler(func(*nats.Conn) { s.reconnected.Add(1) }),
		nats.ClosedHandler(func(*nats.Conn) { s.closed.Add(1) }),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			s.asyncErrors.Add(1)
			fmt.Fprintf(os.Stderr, "async %s: %v\n", role, err)
		}))
	if err != nil {
		return nil, err
	}
	s.nc = nc
	s.js, err = nc.JetStream(nats.MaxWait(bound))
	if err != nil {
		nc.Close()
		return nil, err
	}
	info, err := s.connection()
	if err != nil {
		nc.Close()
		return nil, err
	}
	if info.Server != name || info.Remote != addr || nc.Opts.AllowReconnect {
		nc.Close()
		return nil, fmt.Errorf("expected a single connection to %s at %s, got %+v", name, addr, info)
	}
	s.identity = info
	emit("dial", map[string]any{"role": role, "connection": info, "pid": os.Getpid(), "allow_reconnect": nc.Opts.AllowReconnect})
	return s, nil
}

func (s *session) connection() (Connection, error) {
	nc := s.nc
	if err := nc.FlushTimeout(bound); err != nil {
		return Connection{}, err
	}
	if !nc.IsConnected() {
		return Connection{}, errors.New("connection lost")
	}
	cid, err := nc.GetClientID()
	if err != nil {
		return Connection{}, err
	}
	c := Connection{Server: nc.ConnectedServerName(), ID: nc.ConnectedServerId(), CID: cid,
		Local: nc.LocalAddr(), Remote: nc.ConnectedAddr(), Reconnects: nc.Stats().Reconnects,
		Disconnects: s.disconnects.Load(), Reconnected: s.reconnected.Load(),
		Closed: s.closed.Load(), AsyncErrors: s.asyncErrors.Load()}
	return c, c.check(s.identity)
}

func (s *session) info(deadline time.Time) (View, error) {
	var v View
	var err error
	wait := func() nats.JSOpt {
		return nats.MaxWait(max(time.Nanosecond, min(3*time.Second, time.Until(deadline))))
	}
	v.Stream, err = s.js.StreamInfo(stream, wait())
	if err != nil {
		return v, err
	}
	for i, name := range names {
		v.Consumers[i], err = s.js.ConsumerInfo(stream, name, wait())
		if err != nil {
			return v, err
		}
	}
	return v, nil
}

// Only informational requests can be sampled again during a transition.
// Every complete read must preserve the expected identity and positions.
func (s *session) observe(label string, want [2]uint64, first *Snapshot, stopped string) (View, error) {
	deadline := time.Now().Add(35 * time.Second)
	for {
		started := time.Now()
		if !started.Before(deadline) {
			return View{}, fmt.Errorf("%s: no settled R3 observation", label)
		}
		v, err := s.info(deadline)
		if err == nil {
			if invalid := v.check(want, first); invalid != nil {
				emit("invalid", map[string]any{"stage": label, "view": v})
				return v, fmt.Errorf("%s: %w", label, invalid)
			}
			if v.ready(stopped) && time.Now().Before(deadline) {
				return v, nil
			}
			emit("converging", map[string]any{"stage": label, "view": v})
		} else {
			api := "StreamInfo"
			if v.Stream != nil {
				api = "ConsumerInfo/WORK"
				if v.Consumers[0] != nil {
					api = "ConsumerInfo/AUDIT"
				}
			}
			invalid := v.validate(want, first, true)
			fields := map[string]any{"stage": label, "error": err.Error(), "api": api, "partial": v,
				"read_started": started.UTC(), "read_ns": time.Since(started).Nanoseconds()}
			var response *nats.APIError
			if errors.As(err, &response) {
				fields["response"] = response
			}
			emit("read-error", fields)
			if invalid != nil {
				return v, fmt.Errorf("%s: %w", label, invalid)
			}
			if !resampleInfo(label, err) {
				return v, fmt.Errorf("%s: %w", label, err)
			}
		}
		time.Sleep(min(250*time.Millisecond, time.Until(deadline)))
	}
}

func (s *session) barrier(label string, v View) error {
	c, err := s.connection()
	if err != nil {
		return err
	}
	emit("barrier", map[string]any{"stage": label, "view": v, "connection": c})
	if !commands.Scan() || commands.Text() != label {
		return fmt.Errorf("driver did not release %s", label)
	}
	return nil
}

func setup(addr string) (View, error) {
	s, err := dial("A", addr, "setup")
	if err != nil {
		return View{}, err
	}
	defer s.nc.Close()
	created, err := s.js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{subject}, Storage: nats.FileStorage, Replicas: 3})
	if err != nil {
		return View{}, fmt.Errorf("create stream: %w", err)
	}
	emit("stream", map[string]any{"info": created})
	for _, name := range names {
		c, err := s.js.AddConsumer(stream, &nats.ConsumerConfig{Durable: name, FilterSubject: subject,
			AckPolicy: nats.AckExplicitPolicy, Replicas: 3})
		if err != nil {
			return View{}, fmt.Errorf("create %s: %w", name, err)
		}
		emit("consumer", map[string]any{"info": c})
	}
	for i, body := range items {
		ack, err := s.js.Publish(subject, []byte(body))
		if err != nil {
			return View{}, fmt.Errorf("publish %d: %w", i+1, err)
		}
		if ack == nil || ack.Duplicate || ack.Stream != stream || ack.Sequence != uint64(i+1) {
			return View{}, fmt.Errorf("incorrect publish receipt %+v", ack)
		}
		emit("published", map[string]any{"receipt": ack, "body": body})
	}
	v, err := s.observe("setup", [2]uint64{}, nil, "")
	if err == nil {
		emit("setup", map[string]any{"view": v})
	}
	return v, err
}

type readers [2]*nats.Subscription

func (s *session) consume(handles readers, step Step, first *Snapshot, stopped, leader string) (View, error) {
	label := fmt.Sprintf("%s-%d", names[step.Reader], step.Next)
	sub := handles[step.Reader]
	if !sub.IsValid() {
		return View{}, fmt.Errorf("%s original subscription invalid", label)
	}
	msgs, err := sub.Fetch(1, nats.MaxWait(bound))
	if err != nil {
		return View{}, fmt.Errorf("fetch %s: %w", label, err)
	}
	if len(msgs) != 1 {
		return View{}, fmt.Errorf("%s got %d messages", label, len(msgs))
	}
	msg := msgs[0]
	meta, err := msg.Metadata()
	if err != nil {
		return View{}, err
	}
	emit("delivery", map[string]any{"stage": label, "subject": msg.Subject, "body": string(msg.Data), "metadata": meta})
	if err := delivery(meta, msg.Subject, msg.Data, step); err != nil {
		return View{}, err
	}
	if err := msg.AckSync(); err != nil {
		return View{}, fmt.Errorf("AckSync %s: %w", label, err)
	}
	emit("confirmed", map[string]any{"stage": label})
	v, err := s.observe(label, step.After, first, stopped)
	if err != nil {
		return v, err
	}
	if v.Stream.Cluster.Leader != leader {
		return v, fmt.Errorf("%s: unexpected stream leader %s", label, v.Stream.Cluster.Leader)
	}
	c, err := s.connection()
	if err != nil {
		return v, err
	}
	emit("progress", map[string]any{"stage": label, "view": v, "connection": c})
	return v, nil
}

func observer(name, addr, role string, first *Snapshot) (View, error) {
	s, err := dial(name, addr, role)
	if err != nil {
		return View{}, err
	}
	defer s.nc.Close()
	v, err := s.observe(role, [2]uint64{3, 2}, first, "")
	if err != nil {
		return v, err
	}
	c, err := s.connection()
	if err != nil {
		return v, err
	}
	emit("observer", map[string]any{"role": role, "view": v, "connection": c})
	return v, nil
}

func execute(addrs map[string]string, pick int) error {
	initial, err := setup(addrs["A"])
	if err != nil {
		return err
	}
	old := initial.Stream.Cluster.Leader
	follower, err := survivor(old, pick)
	if err != nil {
		return err
	}
	s, err := dial(follower, addrs[follower], "retained")
	if err != nil {
		return err
	}
	defer s.nc.Close()
	var pulls readers
	for i, name := range names {
		pulls[i], err = s.js.PullSubscribe(subject, name, nats.Bind(stream, name))
		if err != nil {
			return fmt.Errorf("bind %s: %w", name, err)
		}
		emit("bound", map[string]any{"name": name})
	}
	first := &initial.State
	want, steps, err := plan("before")
	if err != nil {
		return err
	}
	v, err := s.observe("initial", want, first, "")
	if err != nil {
		return err
	}
	if v.Stream.Cluster.Leader != old {
		return errors.New("stream leader moved before the test")
	}
	if err := s.barrier("initial", v); err != nil {
		return err
	}
	for _, step := range steps {
		if _, err = s.consume(pulls, step, first, "", old); err != nil {
			return err
		}
	}
	want, steps, err = plan("resume")
	if err != nil {
		return err
	}
	v, err = s.observe("before", want, first, "")
	if err != nil {
		return err
	}
	if v.Stream.Cluster.Leader != old || old == s.identity.Server {
		return errors.New("not connected to a current follower")
	}
	if err := s.barrier("before", v); err != nil {
		return err
	}

	v, err = s.observe("elected", want, first, old)
	if err != nil {
		return err
	}
	next := v.Stream.Cluster.Leader
	if next == old {
		return errors.New("stream did not change leader")
	}
	if err := s.barrier("elected", v); err != nil {
		return err
	}
	for _, step := range steps {
		v, err = s.consume(pulls, step, first, old, next)
		if err != nil {
			return err
		}
	}
	if err := s.barrier("advanced", v); err != nil {
		return err
	}

	final := steps[len(steps)-1].After
	v, err = s.observe("joined", final, first, "")
	if err != nil {
		return err
	}
	if err := s.barrier("joined", v); err != nil {
		return err
	}
	if _, err = observer(old, addrs[old], "returned", first); err != nil {
		return err
	}
	v, err = s.observe("final", final, first, "")
	if err != nil {
		return err
	}
	for _, p := range pulls {
		if !p.IsValid() {
			return errors.New("subscription lost before final verification")
		}
	}
	return s.barrier("final", v)
}

func run() error {
	ports := flag.String("ports", "", "three loopback ports in A,B,C order")
	pick := flag.Int("pick", 0, "index among the two followers")
	cold := flag.String("disk-read", "", "read positions only through the named node on final disk check")
	flag.Parse()
	ps := strings.Split(*ports, ",")
	if len(ps) != 3 {
		return errors.New("three ports required")
	}
	addrs := map[string]string{}
	for i, name := range nodes {
		port, err := strconv.Atoi(ps[i])
		if err != nil || port < 1024 || port > 65535 {
			return errors.New("invalid test port")
		}
		addrs[name] = fmt.Sprintf("127.0.0.1:%d", port)
	}
	if *cold != "" {
		addr, ok := addrs[*cold]
		if !ok {
			return errors.New("invalid observer")
		}
		_, err := observer(*cold, addr, "disk", nil)
		return err
	}
	return execute(addrs, *pick)
}

func main() {
	if err := run(); err != nil {
		emit("failed", map[string]any{"error": err.Error()})
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	emit("done", map[string]any{})
}
