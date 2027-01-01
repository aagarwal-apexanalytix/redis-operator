package startguard

import (
	"bytes"
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	errDNSSilent = &net.DNSError{Err: "i/o timeout", IsTimeout: true, IsTemporary: true}
	errDNSBroken = &net.DNSError{Err: "server misbehaving", IsTemporary: true}
)

// withoutDNS is a pod that is cut off from everything: its Redis hangs in the lookup of its master.
func withoutDNS(fault error) (w *world, back func()) {
	w = slowCopy(0)
	restore := w.cutOff("r-0")
	w.dnsFault, w.own = fault, ownRedis{hangs: true}
	return w, func() { restore(); w.dnsFault, w.own = nil, ownRedis{} }
}

func TestAnswerOfDNS(t *testing.T) {
	refused := &net.OpError{Op: "dial", Err: errors.New("connection refused")}
	for name, tt := range map[string]struct {
		first, second error // for the two other pods
		works         bool
	}{
		"both are found":            {nil, nil, true},
		"no such name is an answer": {errNoSuchName, errNoSuchName, true},
		"one answer is enough":      {errDNSSilent, errNoSuchName, true},
		"time-out":                  {errDNSSilent, errDNSSilent, false},
		"a server with a fault":     {errDNSBroken, errDNSBroken, false},
		"refused":                   {refused, refused, false},
	} {
		t.Run(name, func(t *testing.T) {
			set := setFor(fakeNet{})
			set.Resolve = func(_ context.Context, host string) ([]string, error) {
				switch host {
				case "r-0." + domain + ".":
					return []string{"10.0.0.10"}, nil // the own name, from the hosts file
				case "r-1." + domain + ".":
					return nil, tt.first
				case "r-2." + domain + ".":
					return nil, tt.second
				case "sentinels":
					return nil, errDNSSilent
				}
				t.Error("asked for " + host)
				return nil, errDNSSilent
			}
			view := set.Look(context.Background())
			assert.Equal(t, tt.works, view.Names)
			assert.Equal(t, errors.Is(tt.first, errNoSuchName) && errors.Is(tt.second, errNoSuchName), view.Gone, "an unanswered lookup is not gone")
		})
	}
}

func TestNeverTheMasterWithoutDNS(t *testing.T) {
	for name, fault := range map[string]error{"time-out": errDNSSilent, "a server with a fault": errDNSBroken} {
		t.Run(name, func(t *testing.T) {
			text := logged(t)
			w, _ := withoutDNS(fault)
			w.then = map[time.Duration]func(){
				50 * time.Second: func() { assert.NotContains(t, text.String(), "ALARM") },
				90 * time.Second: func() { assert.Contains(t, text.String(), "ALARM: "+noNames) },
			}
			help(w, 30*time.Minute)
			assert.Empty(t, w.log)
			assert.Equal(t, 3, bytes.Count(text.Bytes(), []byte("ALARM: "+noNames)), "again every 10 minutes")
			assert.Equal(t, 3, strings.Count(text.String(), "ALARM: "), "no other alarm")
		})
	}
}

func TestDNSAndTheMasterComeBack(t *testing.T) {
	text := logged(t)
	w, back := withoutDNS(errDNSSilent)
	w.then = map[time.Duration]func(){15 * time.Minute: func() {
		back()
		w.follow("r-0", "r-2")
	}}
	done := help(w, 20*time.Minute)
	assert.GreaterOrEqual(t, done, 15*time.Minute)
	assert.Less(t, done, 15*time.Minute+30*time.Second)
	assert.Equal(t, []string{"r-2"}, w.masters())
	assert.Equal(t, normalPriority, w.priority["r-0"], "it has its copy, Sentinel may pick it")
	assert.Contains(t, text.String(), "no alarm any more")
}

func TestTenMinutesStartAgainWithDNS(t *testing.T) {
	text := logged(t)
	w, _ := withoutDNS(errDNSSilent)
	w.then = map[time.Duration]func(){
		15 * time.Minute:                func() { w.dnsFault, w.own = nil, ownRedis{} }, // it is the only pod
		24*time.Minute + 50*time.Second: func() { assert.Empty(t, w.log) },
	}
	help(w, 25*time.Minute+20*time.Second)
	assert.Equal(t, []string{"r-0"}, w.masters())
	assert.Equal(t, 3, strings.Count(text.String(), "ALARM: "+noNames), "one text for the whole time")
}

func TestOneLookWithoutDNSDoesNotCount(t *testing.T) {
	w := slowCopy(0)
	w.cutOff("r-0")
	w.then = map[time.Duration]func(){9*time.Minute + 50*time.Second: func() { assert.Empty(t, w.log) }}
	for minute := range 11 {
		at := time.Duration(minute) * time.Minute
		w.then[at+30*time.Second] = func() { w.dnsFault = errDNSSilent }
		w.then[at+32*time.Second] = func() { w.dnsFault = nil }
	}
	help(w, 10*time.Minute+20*time.Second)
	assert.Equal(t, []string{"r-0"}, w.masters())
}

// alone0 is a pod that is cut off from everything but DNS.
func alone0() *world {
	w := slowCopy(0)
	w.cutOff("r-0")
	return w
}

func TestNeverTheMasterWhileDNSListsAnother(t *testing.T) {
	lookups := 0
	for name, has := range map[string]func(pod string) bool{
		"old address is kept": func(pod string) bool { return pod == "r-1" },
		"two DNS servers that differ": func(pod string) bool {
			if pod == "r-1" {
				lookups++
			}
			return pod == "r-1" && lookups%3 == 0 // one look finds none, the next one finds it
		},
	} {
		t.Run(name, func(t *testing.T) {
			text, w := logged(t), alone0()
			w.listed = has
			w.then = map[time.Duration]func(){
				50 * time.Second: func() { assert.NotContains(t, text.String(), "ALARM") },
				90 * time.Second: func() { assert.Contains(t, text.String(), "ALARM: "+listed([]string{"r-1"})) },
			}
			help(w, 30*time.Minute)
			assert.Empty(t, w.log)
			assert.Equal(t, 3, strings.Count(text.String(), "ALARM: "+listed([]string{"r-1"})), "again every 10 minutes")
			assert.Equal(t, 3, strings.Count(text.String(), "ALARM: "), "no other alarm")
		})
	}
}

func TestTenMinutesFromTheLastAddress(t *testing.T) {
	w := alone0()
	w.listed = func(string) bool { return true }
	w.then = map[time.Duration]func(){
		2 * time.Minute:                 func() { w.listed = nil },
		11*time.Minute + 50*time.Second: func() { assert.Empty(t, w.log) },
	}
	help(w, 12*time.Minute+20*time.Second)
	assert.Equal(t, []string{"r-0"}, w.masters())
}

func TestOneNameWithoutAnAnswerIsNotGone(t *testing.T) {
	text, w := logged(t), alone0()
	w.unanswered = "r-2"
	w.then = map[time.Duration]func(){20 * time.Minute: func() {
		assert.Empty(t, w.log)
		assert.Contains(t, text.String(), "ALARM: "+unsure)
		w.unanswered = ""
	}}
	help(w, 20*time.Minute+20*time.Second)
	assert.Equal(t, []string{"r-0"}, w.masters())
}

func TestAnAddressDuringThePromotion(t *testing.T) {
	w := alone0()
	w.after = func(command string) {
		if command == "priority r-0" {
			w.after, w.listed = nil, func(pod string) bool { return pod == "r-2" }
		}
	}
	help(w, 15*time.Minute)
	assert.Empty(t, w.masters(), "%v", w.log)
	assert.Equal(t, []string{"priority r-0", "priority r-0"}, w.log)
	assert.Equal(t, parkedPriority, w.priority["r-0"])
}

func TestDNSFailsDuringThePromotion(t *testing.T) {
	w := slowCopy(0)
	w.cutOff("r-0")
	w.after = func(command string) {
		if command == "priority r-0" {
			w.after, w.dnsFault = nil, errDNSSilent
		}
	}
	help(w, 15*time.Minute)
	assert.Empty(t, w.masters(), "%v", w.log)
	assert.Equal(t, []string{"priority r-0", "priority r-0"}, w.log)
	assert.Equal(t, parkedPriority, w.priority["r-0"])
}

// together runs the helpers of all pods, each with its own clock, until the time. It tells which ones are done.
type together struct {
	helpers []*Helper
	clocks  []*clock
	done    []bool
}

func allOf(w *world) *together {
	all := &together{done: make([]bool, len(names))}
	for number := range names {
		h, c := helperOf(w, number)
		all.helpers, all.clocks = append(all.helpers, h), append(all.clocks, c)
	}
	return all
}

func (a *together) until(at time.Duration) {
	for {
		next := -1
		for i, c := range a.clocks {
			if !a.done[i] && (next < 0 || c.now().Before(a.clocks[next].now())) {
				next = i
			}
		}
		if next < 0 || a.clocks[next].since(newClock().now()) >= at {
			return
		}
		a.done[next] = a.helpers[next].once(context.Background())
		a.clocks[next].sleep(context.Background(), helperPause)
	}
}

// All pods restart while DNS is away. They do not find each other at once when it is back.
func TestWholeSetWithoutDNS(t *testing.T) {
	text := logged(t)
	w := &world{
		pods:     map[string]*redis.DataState{"r-0": replica(0), "r-1": replica(0), "r-2": replica(0)},
		priority: map[string]int{}, named: "r-0", noSentinel: true, dnsFault: errDNSSilent, own: ownRedis{hangs: true},
	}
	w.after = func(command string) { assert.LessOrEqual(t, len(w.masters()), 1, command) }
	all := allOf(w)
	all.until(15 * time.Minute)
	assert.Empty(t, w.log)
	assert.Equal(t, 6, strings.Count(text.String(), "ALARM: "+noNames), "each pod, two times")

	w.dnsFault, w.own, w.hidden = nil, ownRedis{}, true
	all.until(16*time.Minute + 30*time.Second)
	assert.Empty(t, w.log)

	w.hidden, w.noSentinel = false, false
	all.until(25 * time.Minute)
	assert.Equal(t, []string{"r-0"}, w.masters())
	assert.Equal(t, []bool{true, true, true}, all.done)
	assert.Equal(t, 1, strings.Count(strings.Join(w.log, "\n"), "promote "), "%v", w.log)
	assert.NotContains(t, w.log, "failover")
	assert.Equal(t, map[string]int{"r-0": normalPriority, "r-1": normalPriority, "r-2": normalPriority}, w.priority)
}

func TestStartWithoutDNSIsParked(t *testing.T) {
	set := setFor(fakeNet{})
	set.Resolve = func(_ context.Context, host string) ([]string, error) {
		if host == "r-0."+domain+"." {
			return []string{"10.0.0.10"}, nil
		}
		return nil, errDNSSilent
	}
	conf, c := filepath.Join(t.TempDir(), "redis.conf"), newClock()
	require.NoError(t, os.WriteFile(conf, []byte("port 6379\n"), 0o600))
	start, err := prepare(context.Background(), set, conf, c.now, c.sleep)
	require.NoError(t, err)
	assert.Equal(t, Start{Rule: "R5", Way: Park, Pod: "r-1"}, start)
}
