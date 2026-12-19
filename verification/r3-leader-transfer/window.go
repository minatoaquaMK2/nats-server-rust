// SPDX-License-Identifier: Apache-2.0
// Extra observations during shutdown. The original dual-consumer SDK stays intact.
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
)

const stream = "WINDOW"
const subject = "window.test"

type session struct {
	nc  *nats.Conn
	js  nats.JetStreamContext
	cid uint64
}

func dial(name, port string) (*session, error) {
	nc, err := nats.Connect("nats://127.0.0.1:"+port, nats.NoReconnect(), nats.Timeout(3*time.Second))
	if err != nil {
		return nil, err
	}
	js, err := nc.JetStream(nats.MaxWait(4 * time.Second))
	if err != nil {
		nc.Close()
		return nil, err
	}
	cid, err := nc.GetClientID()
	if err != nil || cid == 0 || nc.ConnectedServerName() != name || nc.Opts.AllowReconnect {
		nc.Close()
		return nil, fmt.Errorf("expected one connection to %s", name)
	}
	return &session{nc, js, cid}, nil
}

type observation struct {
	API        string
	Name       string
	Start, End int64
	Info       *nats.StreamInfo
	Ack        *nats.PubAck
	Error      string
	Response   *nats.APIError
}

func (s *session) observe(publish bool, result chan<- observation) {
	r := observation{Name: s.nc.ConnectedServerName(), Start: time.Now().UnixNano()}
	var err error
	if publish {
		r.API = "Publish"
		r.Ack, err = s.js.Publish(subject, []byte("only once"), nats.RetryAttempts(0))
	} else {
		r.API = "StreamInfo"
		r.Info, err = s.js.StreamInfo(stream)
	}
	r.End = time.Now().UnixNano()
	if err != nil {
		r.Error = err.Error()
		errors.As(err, &r.Response)
	}
	result <- r
}

func run() error {
	ports := flag.String("ports", "", "ordered A,B,C client ports")
	flag.Parse()
	list := strings.Split(*ports, ",")
	if len(list) != 3 {
		return errors.New("expected three ports")
	}
	out := json.NewEncoder(os.Stdout)
	in := bufio.NewScanner(os.Stdin)
	clients := map[string]*session{}
	for i, name := range []string{"A", "B", "C"} {
		s, err := dial(name, list[i])
		if err != nil {
			return err
		}
		defer s.nc.Close()
		clients[name] = s
	}
	si, err := clients["A"].js.AddStream(&nats.StreamConfig{Name: stream, Subjects: []string{subject}, Storage: nats.FileStorage, Replicas: 3})
	if err != nil {
		return err
	}
	if si.Cluster == nil || clients[si.Cluster.Leader] == nil || len(si.Cluster.Replicas) != 2 || si.State.Msgs != 0 {
		return errors.New("missing initial R3 cluster")
	}
	old := si.Cluster.Leader
	var peers []*session
	for _, name := range []string{"A", "B", "C"} {
		if name != old {
			peers = append(peers, clients[name])
		}
	}
	if err = out.Encode(map[string]any{"event": "ready", "view": si, "pid": os.Getpid()}); err != nil {
		return err
	}
	if !in.Scan() {
		return errors.New("missing shutdown barrier")
	}
	mode := in.Text()
	observations := make(chan observation, 2)
	switch mode {
	case "bounded":
		peers[0].observe(false, observations)
		r := <-observations
		if err = out.Encode(map[string]any{"event": "remaining", "read": r}); err != nil {
			return err
		}
		if r.Error != "" || r.Info == nil || r.Info.Cluster == nil || r.Info.Cluster.Leader != old {
			return errors.New("lost leader before second stop")
		}
		return nil
	case "overlap":
		// Both are independent single calls issued by the original followers.
		go peers[0].observe(false, observations)
		go peers[1].observe(true, observations)
		a, b := <-observations, <-observations
		if err = out.Encode(map[string]any{"event": "during", "calls": []observation{a, b}}); err != nil {
			return err
		}
		if a.Error != "" || b.Error != "" {
			return errors.New("single attempt failed")
		}
		if !in.Scan() || in.Text() != "exited" {
			return errors.New("missing exit barrier")
		}
		peers[0].observe(false, observations)
		after := <-observations
		if err = out.Encode(map[string]any{"event": "after", "read": after}); err != nil {
			return err
		}
		for _, p := range peers {
			cid, e := p.nc.GetClientID()
			if e != nil || cid != p.cid || p.nc.Stats().Reconnects != 0 || !p.nc.IsConnected() {
				return errors.New("connection changed")
			}
		}
		return nil
	default:
		return fmt.Errorf("unexpected phase %q", mode)
	}
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
