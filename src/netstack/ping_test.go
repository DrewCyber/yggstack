package netstack

import (
	"context"
	"net"
	"testing"
	"time"
)

// RunPing reports synchronously, so a callback that appends collects the
// whole session.
func TestRunPingToAnotherNode(t *testing.T) {
	_, b, coreA := connectedStacks(t)
	var events []PingEvent
	b.RunPing(context.Background(), net.IP(coreA.Address()), 5, 2*time.Second, 200*time.Millisecond,
		func(event PingEvent) { events = append(events, event) })

	// The first probe to a never-contacted destination can be lost to the
	// overlay's path lookup.
	checkSession(t, events, "completed", 4)
}

func TestRunPingToSelf(t *testing.T) {
	c := newNode(t)
	s, err := CreateYggdrasilNetstack(c)
	if err != nil {
		t.Fatal(err)
	}
	var events []PingEvent
	s.RunPing(context.Background(), net.IP(c.Address()), 3, 2*time.Second, 50*time.Millisecond,
		func(event PingEvent) { events = append(events, event) })

	checkSession(t, events, "completed", 2)
}

// A cancelled context ends the session without a result for the probe in
// flight.
func TestRunPingStopsOnCancel(t *testing.T) {
	c := newNode(t)
	s, err := CreateYggdrasilNetstack(c)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var events []PingEvent
	s.RunPing(ctx, net.IP(c.Address()), 0, 2*time.Second, 50*time.Millisecond, func(event PingEvent) {
		events = append(events, event)
		if event.Seq == 2 {
			cancel()
		}
	})

	checkSession(t, events, "stopped", 2)
}

func TestIsYggAddress(t *testing.T) {
	for _, test := range []struct {
		ip   string
		want bool
	}{
		{"200:1234::1", true},
		{"300:1234::1", true},
		{"100:1234::1", false},
		{"2001:db8::1", false},
		{"127.0.0.1", false},
		{"not an address", false},
	} {
		if got := IsYggAddress(net.ParseIP(test.ip)); got != test.want {
			t.Errorf("IsYggAddress(%q) = %v, want %v", test.ip, got, test.want)
		}
	}
}

// checkSession requires the session to end with reason and at least minReplies
// answered probes.
func checkSession(t *testing.T, events []PingEvent, reason string, minReplies int) {
	t.Helper()
	if len(events) == 0 || !events[len(events)-1].Done {
		t.Fatalf("the session did not end: %+v", events)
	}
	replies := 0
	for _, event := range events[:len(events)-1] {
		if event.Done {
			t.Fatalf("an event followed the end of the session: %+v", events)
		}
		if event.Err == nil {
			replies++
		}
	}
	if last := events[len(events)-1]; last.Reason != reason || last.Err != nil {
		t.Fatalf("the session ended with %+v, want reason %q", last, reason)
	}
	if replies < minReplies {
		t.Fatalf("%d probes were answered, want at least %d: %+v", replies, minReplies, events)
	}
}
