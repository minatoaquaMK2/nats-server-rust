// SPDX-License-Identifier: Apache-2.0
// nats.go probes on three pinned, non-reconnecting connections. Commands
// from the parent use stdin. No test driver traffic goes on the routes.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

const (
	stream  = "OBSERVE"
	subject = "observe.values"
	durable = "WORK"
)

type session struct {
	nc *nats.Conn
	js nats.JetStreamContext
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func (s session) publish(seq int) *nats.PubAck {
	ack, err := s.js.Publish(subject, []byte(fmt.Sprintf("v%d", seq)), nats.RetryAttempts(0))
	must(err)
	if ack.Stream != stream || ack.Sequence != uint64(seq) || ack.Duplicate {
		panic("bad PubAck")
	}
	return ack
}

func (s session) setup() any {
	_, err := s.js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{subject}, Storage: nats.FileStorage, Replicas: 3})
	must(err)
	_, err = s.js.AddConsumer(stream, &nats.ConsumerConfig{Durable: durable, FilterSubject: subject, AckPolicy: nats.AckExplicitPolicy, Replicas: 3})
	must(err)
	return s.publish(1)
}

func (s session) advance() any {
	ack := s.publish(2)
	sub, err := s.js.PullSubscribe(subject, durable, nats.Bind(stream, durable))
	must(err)
	defer sub.Unsubscribe()
	msgs, err := sub.Fetch(1, nats.MaxWait(6*time.Second))
	must(err)
	if len(msgs) != 1 || string(msgs[0].Data) != "v1" {
		panic("wrong message")
	}
	md, err := msgs[0].Metadata()
	must(err)
	if md.Sequence.Stream != 1 || md.Sequence.Consumer != 1 {
		panic("wrong delivery")
	}
	must(msgs[0].AckSync(nats.AckWait(6 * time.Second)))
	return map[string]any{"ack": ack, "confirmed": md.Sequence}
}

// One session per reader in both modes. A serial caller waits for the
// preceding result. A concurrent group starts together, with no server-side
// delay, batching option or modified consistency policy.
func group(endpoints []session, parallel bool) []map[string]any {
	const n = 16
	readers := make([]session, n)
	rows := make([]map[string]any, n)
	for i := range readers {
		s := endpoints[i%len(endpoints)]
		nc, err := nats.Connect("nats://"+s.nc.ConnectedAddr(), nats.NoReconnect(), nats.Timeout(4*time.Second))
		must(err)
		defer nc.Close()
		if nc.ConnectedServerId() != s.nc.ConnectedServerId() {
			panic("unexpected endpoint")
		}
		js, err := nc.JetStream(nats.MaxWait(4 * time.Second))
		must(err)
		readers[i] = session{nc, js}
	}
	read := func(i int) {
		r := readers[i]
		sent := r.nc.Stats().OutMsgs
		name := "stream"
		start := time.Now()
		var data any
		var err error
		if i%2 == 0 {
			data, err = r.js.StreamInfo(stream)
		} else {
			name = "consumer"
			data, err = r.js.ConsumerInfo(stream, durable)
		}
		stop := time.Now()
		row := map[string]any{"method": name, "info": data, "start": start.UnixNano(), "stop": stop.UnixNano(),
			"sent": r.nc.Stats().OutMsgs - sent, "server": r.nc.ConnectedServerId(), "socket": r.nc.LocalAddr(),
			"origin": r.nc.ConnectedServerName()}
		if err != nil {
			row["error"] = err.Error()
			var api *nats.APIError
			if errors.As(err, &api) {
				row["api"] = api
			}
		}
		rows[i] = row
	}
	if parallel {
		var ready, done sync.WaitGroup
		start := make(chan struct{})
		ready.Add(n)
		done.Add(n)
		for i := range readers {
			go func(i int) { defer done.Done(); ready.Done(); <-start; read(i) }(i)
		}
		ready.Wait()
		close(start)
		done.Wait()
	} else {
		for i := range readers {
			read(i)
		}
	}
	return rows
}

func main() {
	sessions := make(map[string]session)
	for i, arg := range os.Args[1:] {
		node := string(rune('A' + i))
		nc, err := nats.Connect("nats://127.0.0.1:"+arg, nats.NoReconnect(), nats.Name("observe-"+node), nats.Timeout(5*time.Second))
		must(err)
		defer nc.Close()
		if nc.ConnectedServerName() != node || nc.Opts.AllowReconnect {
			panic("unexpected connection")
		}
		js, err := nc.JetStream(nats.MaxWait(6 * time.Second))
		must(err)
		sessions[node] = session{nc, js}
	}
	in := bufio.NewScanner(os.Stdin)
	out := json.NewEncoder(os.Stdout)
	for in.Scan() {
		var node, method string
		var ms int
		_, err := fmt.Sscan(in.Text(), &node, &method, &ms)
		must(err)
		s := sessions[node]
		cid, err := s.nc.GetClientID()
		must(err)
		sent := s.nc.Stats().OutMsgs
		opts := nats.MaxWait(time.Duration(ms) * time.Millisecond)
		start := time.Now()
		var data any
		switch method {
		case "setup":
			data = s.setup()
		case "advance":
			data = s.advance()
		case "serial", "burst":
			data = group([]session{s}, method == "burst")
		case "spread":
			data = group([]session{sessions["A"], sessions["B"], sessions["C"]}, true)
		case "stream":
			data, err = s.js.StreamInfo(stream, opts)
		case "consumer":
			data, err = s.js.ConsumerInfo(stream, durable, opts)
		default:
			panic("unknown operation")
		}
		elapsed := time.Since(start)
		if s.nc.ConnectedServerName() != node || !s.nc.IsConnected() || s.nc.Stats().Reconnects != 0 {
			panic("lost pinned connection")
		}
		row := map[string]any{"node": node, "method": method, "info": data, "cid": cid, "server": s.nc.ConnectedServerId(),
			"socket": s.nc.LocalAddr(), "sent": s.nc.Stats().OutMsgs - sent, "elapsed_ns": elapsed.Nanoseconds(),
			"started": start.UTC(), "limit_ms": ms}
		if err != nil {
			row["error"] = err.Error()
			var api *nats.APIError
			if errors.As(err, &api) {
				row["api"] = api
			}
		}
		must(out.Encode(row))
	}
	must(in.Err())
}
