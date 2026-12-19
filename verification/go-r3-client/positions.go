// SPDX-License-Identifier: Apache-2.0
package main

import "fmt"

const (
	stream  = "ORDERS"
	subject = "orders.events"
)

var names = [2]string{"WORK", "AUDIT"}
var items = [...]string{"order-1", "order-2", "order-3", "order-4", "order-5"}

type Position struct {
	DeliveredConsumer, DeliveredStream uint64
	AckConsumer, AckStream             uint64
	Pending                            uint64
	Outstanding                        int
}

type Snapshot struct {
	StreamCreated string
	Created       [2]string
	Positions     [2]Position
}

type Step struct {
	Reader int
	Next   uint64
	After  [2]uint64
}

func plan(phase string) (before [2]uint64, steps []Step, err error) {
	switch phase {
	case "before":
		return [2]uint64{}, []Step{
			{0, 1, [2]uint64{1, 0}},
			{1, 1, [2]uint64{1, 1}},
			{0, 2, [2]uint64{2, 1}},
		}, nil
	case "resume":
		return [2]uint64{2, 1}, []Step{
			{1, 2, [2]uint64{2, 2}},
			{0, 3, [2]uint64{3, 2}},
		}, nil
	default:
		return before, nil, fmt.Errorf("unknown phase %q", phase)
	}
}

func (s Snapshot) check(want [2]uint64) error {
	if s.StreamCreated == "" {
		return fmt.Errorf("missing stream identity")
	}
	for i, n := range want {
		if s.Created[i] == "" || n > uint64(len(items)) {
			return fmt.Errorf("missing identity or invalid position for %s", names[i])
		}
		p := Position{n, n, n, n, uint64(len(items)) - n, 0}
		if s.Positions[i] != p {
			return fmt.Errorf("%s: position %+v, want %+v", names[i], s.Positions[i], p)
		}
	}
	return nil
}
