package main

import (
	"math"
	"path/filepath"
	"testing"
	"time"
)

func TestTheSearchStatusFollowsACodeFromGatheringToFitted(t *testing.T) {
	s := newFamilyShadow(filepath.Join(t.TempDir(), "fit.ndjson"), "1", nil)
	base := time.Unix(1_800_000_000, 0)
	feedSharedCode(s, 7, []famRadar{{51.3, 11.7, 4.0, nil}, {49.2, 8.4, 5.3, nil}}, 300, base)
	feedSharedCode(s, 9, []famRadar{{51.3, 11.7, 4.0, nil}}, 8, base)
	now := base.Add(300 * time.Second)
	code := func(iid uint8) (c struct {
		state   string
		place   uint16
		pending uint16
		periods []float64
		out     []string
		bursts  uint32
		span    float64
	}) {
		for _, x := range s.status(now).Codes {
			if x.IID == iid {
				c.state, c.place, c.pending, c.periods, c.out, c.bursts, c.span = x.State, x.Place, x.Pending, x.Periods, x.Outcomes, x.Bursts, x.SpanS
			}
		}
		return
	}

	if c := code(7); c.state != "gathering" || c.bursts < famMinBursts || math.Abs(c.span-300) > 10 {
		t.Fatalf("code 7 with enough bursts over too short a time: %+v", c)
	}
	now = base.Add(famMinSpan + time.Minute)
	if c := code(7); c.state != "due" || c.place != 1 || c.span < famMinSpan.Seconds() {
		t.Fatalf("code 7 before its search: %+v", c)
	}
	if c := code(9); c.state != "gathering" || c.bursts >= famMinBursts {
		t.Fatalf("code 9 with few bursts: %+v", c)
	}

	s.working(7, false)
	if c := code(7); c.state != "searching" {
		t.Fatalf("code 7 during its search: %+v", c)
	}
	s.prepare(7, famRx, now)
	s.done()
	s.iids[7].nextDue = now.Add(famInterval)
	if c := code(7); c.state != "fitting" || c.pending != 2 || len(c.periods) != 2 || c.out[0] != "queued" || c.out[1] != "queued" {
		t.Fatalf("code 7 with two fits queued: %+v", c)
	}
	for len(s.queue) > 0 {
		s.step(now)
	}
	c := code(7)
	if c.state != "waiting" || c.pending != 0 {
		t.Fatalf("code 7 after its fits: %+v", c)
	}
	for i, out := range c.out {
		if out != "usable" {
			t.Errorf("period %.3f: %q, want usable", c.periods[i], out)
		}
	}
}

func TestTheSearchStatusIsSentWithThePace(t *testing.T) {
	s := newFamilyShadow(filepath.Join(t.TempDir(), "fit.ndjson"), "1", nil)
	if msg := s.status(time.Now()); msg.FreeCPU != -1 || msg.IdleFactor != siteFitIdleFactor || msg.MinBursts != famMinBursts {
		t.Fatalf("before any work: %+v", msg)
	}
	s.pace(1.5, 0.8, true)
	if msg := s.status(time.Now()); msg.FreeCPU != 0.8 || msg.IdleFactor != 1.5 {
		t.Fatalf("after: %+v", msg)
	}
}
