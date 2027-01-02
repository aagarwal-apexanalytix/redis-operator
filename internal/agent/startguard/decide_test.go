package startguard

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func pod(number int, change ...func(*Peer)) Peer {
	p := Peer{Name: names[number], Number: number, Answered: true, IDs: []string{"a"}}
	for _, c := range change {
		c(&p)
	}
	return p
}

var names = []string{"r-0", "r-1", "r-2"}

func master(p *Peer)              { p.Master = true }
func silent(p *Peer)              { p.Answered = false }
func busy(p *Peer)                { p.Busy = true }
func linked(p *Peer)              { p.Replicas = 1 }
func other(p *Peer)               { p.IDs = []string{"b"} }
func keys(n int64) func(*Peer)    { return func(p *Peer) { p.Keys = n } }
func at(offset int64) func(*Peer) { return func(p *Peer) { p.Offset = offset } }

// self0 is a look of r-0. named is what a majority of the Sentinels names, "" for no majority.
func self0(named string, peers ...Peer) *View {
	return &View{Self: "r-0", Named: named, Majority: named != "", Sentinels: len(named), Peers: peers}
}

var decideTests = []struct {
	name  string
	view  *View
	waits bool
	want  Start
}{
	{"R1 the named pod is master", self0("r-1", pod(1, master, keys(5)), pod(2)), true, Start{"R1", Follow, "r-1"}},
	{"R1 also when it is empty, this pod is empty too", self0("r-1", pod(1, master), pod(2)), true, Start{"R1", Follow, "r-1"}},
	{"named pod is a replica, another is master", self0("r-1", pod(1), pod(2, master, keys(5))), true, Start{"R2", Follow, "r-2"}},
	{"named pod is silent", self0("r-1", pod(1, silent), pod(2)), true, Start{"R5", Park, "r-1"}},
	{"R2 no majority, one master with keys", self0("", pod(1, master, keys(5)), pod(2)), true, Start{"R2", Follow, "r-1"}},
	{"R2 no majority, one master with a replica", self0("", pod(1, master, linked), pod(2)), true, Start{"R2", Follow, "r-1"}},
	{"no majority, an empty master alone proves nothing", self0("", pod(1, master), pod(2)), true, Start{"R5", Park, "r-1"}},
	{"no majority, two masters", self0("", pod(1, master, keys(5)), pod(2, master, keys(9), other)), true, Start{"R5", Park, "r-2"}},
	{"R3 this pod is named, another has the data", self0("r-0", pod(1, keys(5)), pod(2)), true, Start{"R3", Wait, ""}},
	{"R3 is over, parked at the data", self0("r-0", pod(1), pod(2, keys(5))), false, Start{"R5", Park, "r-2"}},
	{"R4 named and all others are empty", self0("r-0", pod(1), pod(2)), true, Start{"R4", Lead, ""}},
	{"named, one pod is silent", self0("r-0", pod(1), pod(2, silent)), true, Start{"R5", Park, "r-1"}},
	{"named, one pod loads", self0("r-0", pod(1), pod(2, busy)), true, Start{"R5", Park, "r-1"}},
	{"nobody answers", self0("", pod(1, silent), pod(2, silent)), true, Start{"R5", Park, "r-1"}},
	{"first start, no Sentinel, all empty", self0("", pod(1), pod(2)), true, Start{"R5", Park, "r-1"}},
}

func TestDecide(t *testing.T) {
	for _, tt := range decideTests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, Decide(tt.view, tt.waits))
		})
	}
}

func TestMostData(t *testing.T) {
	for _, tt := range []struct {
		name  string
		peers []Peer
		want  string
	}{
		{"same history, the higher offset", []Peer{pod(1, keys(9), at(10)), pod(2, keys(5), at(11))}, "r-2"},
		{"other history, the offset means nothing", []Peer{pod(1, keys(9), at(10)), pod(2, keys(5), at(99), other)}, "r-1"},
		{"a master before its replica", []Peer{pod(1, keys(5), at(12)), pod(2, keys(5), at(11), master)}, "r-2"},
		{"a pod that takes a copy does not count", []Peer{pod(1, keys(9), busy), pod(2, keys(5))}, "r-2"},
		{"all the same, the lower number", []Peer{pod(2, keys(5)), pod(1, keys(5))}, "r-1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := self0("", tt.peers...).mostData()
			if assert.NotNil(t, got) {
				assert.Equal(t, tt.want, got.Name)
			}
		})
	}
	assert.Nil(t, self0("", pod(1), pod(2, silent)).mostData())
}
