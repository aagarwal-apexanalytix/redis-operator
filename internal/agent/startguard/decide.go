// Package startguard (FORK) keeps a Redis pod that comes up without data from starting as an empty master. The pod
// asks the Sentinels and the other pods of its set first, and starts as a replica unless it is proven that no pod
// has data. Everything in decide.go and helper.go is a pure decision, the callers do the asking and the acting.
package startguard

import (
	"errors"
	"slices"
)

// Peer is what another pod of the set said.
type Peer struct {
	Name   string
	Number int
	// Answered is false for a pod that is silent or refuses the login. That never counts as empty.
	Answered bool
	Master   bool
	// Busy is a pod that loads its file or takes a full copy: its number of keys means nothing yet.
	Busy bool
	// Linked is a replica whose link to its master is up.
	Linked bool
	// Upstream is the address that a replica follows.
	Upstream string
	Keys     int64
	Replicas int
	IDs      []string
	Offset   int64
}

// hasData is true only for data that was read.
func (p *Peer) hasData() bool { return p.Answered && p.Keys > 0 }

func (p *Peer) leads() bool { return p.Answered && p.Master }

func (p *Peer) answers() bool { return p.Answered }

func (p *Peer) loads() bool { return p.Answered && p.Busy }

// copied is true for a replica that has its full copy.
func (p *Peer) copied() bool { return p.Answered && !p.Master && p.Linked && !p.Busy }

// covers is true when a replica loses nothing by a copy of this pod.
func (p *Peer) covers(replica *Peer) bool {
	if replica.Keys == 0 {
		return true
	}
	if slices.ContainsFunc(p.IDs, func(id string) bool { return slices.Contains(replica.IDs, id) }) {
		return p.Keys > 0 && p.Offset >= replica.Offset
	}
	return p.Keys >= replica.Keys
}

// empty is true only for a pod that answered and is settled.
func (p *Peer) empty() bool { return p.Answered && !p.Busy && p.Keys == 0 }

// View is one look at the Sentinels and at the other pods.
type View struct {
	// Self is the name of this pod, Number its place in the set.
	Self   string
	Number int
	// Named is the pod of this set that a majority of all Sentinels names, "" when there is no majority or when the
	// address belongs to no pod of the set.
	Named string
	// Sentinels is the number of Sentinels that answered, Majority whether these are more than half of all.
	Sentinels int
	Majority  bool
	// Up is true when a majority of all Sentinels names the pod and does not see it down.
	Up bool
	// Failover is true while a Sentinel says that a failover runs.
	Failover bool
	// Names is true when DNS gave an answer for the name of another pod, also that there is none.
	Names bool
	// Listed are the other pods that DNS has an address for. Gone is true when it says of every other pod that there is
	// no such name. A lookup without an answer says neither.
	Listed []string
	Gone   bool
	// Half is true when DNS said "no such name" for a pod, but the second question had no whole answer.
	Half  bool
	Peers []Peer
	// Me is this pod, for the helper.
	Me *Peer
}

func (v *View) peer(name string) *Peer {
	at := slices.IndexFunc(v.Peers, func(p Peer) bool { return p.Name == name })
	if at < 0 {
		return nil
	}
	return &v.Peers[at]
}

func (v *View) any(is func(*Peer) bool) bool {
	return slices.ContainsFunc(v.Peers, func(p Peer) bool { return is(&p) })
}

// pods are all pods of the set, this one too when it was asked.
func (v *View) pods() []Peer {
	if v.Me == nil {
		return v.Peers
	}
	return append([]Peer{*v.Me}, v.Peers...)
}

func (v *View) anyPod(is func(*Peer) bool) bool {
	return slices.ContainsFunc(v.pods(), func(p Peer) bool { return is(&p) })
}

// pod returns a silent pod for a name that is not in the set.
func (v *View) pod(name string) *Peer {
	for _, p := range v.pods() {
		if p.Name == name {
			return &p
		}
	}
	return &Peer{Name: name}
}

// names is true when a majority of the Sentinels names the pod.
func (v *View) names(pod string) bool { return v.Majority && v.Named == pod }

// reached returns the master that the Sentinels reach although it does not answer this pod, "" when there is none. That
// is a sign of life: only the path between the two pods is broken. When the pod answers, its own answer counts. The
// operator knows from the cluster itself that a pod does not run, so it does not need this.
func (v *View) reached() string {
	if p := v.peer(v.Named); v.Number >= 0 && v.Up && p != nil && !p.Answered {
		return p.Name
	}
	return ""
}

// stillParked is asked before a Sentinel is asked for a failover of a set without a master.
func (v *View) stillParked() error {
	if v.blind() {
		return errors.New("nobody answers now")
	}
	if v.Failover {
		return errRuns
	}
	if v.anyPod((*Peer).leads) || v.reached() != "" {
		return errors.New("the set has a master now")
	}
	return nil
}

// canLead is true for a pod with data when no other one is a master, and that is known.
func (v *View) canLead(pod string) bool {
	p := v.pod(pod)
	other := func(p *Peer) bool { return p.leads() && p.Name != pod }
	return !v.blind() && !v.Failover && v.reached() == "" && p.hasData() && !p.Busy && !v.anyPod(other)
}

func (v *View) allEmpty() bool {
	return !v.any(func(p *Peer) bool { return !p.empty() })
}

// Way says how the pod starts.
type Way int

const (
	// Park starts a read-only replica that Sentinel never picks. It points at Start.Pod.
	Park Way = iota
	// Follow starts a replica of the master Start.Pod.
	Follow
	// Lead starts a master.
	Lead
	// Wait keeps Redis down, so that the Sentinels see it down and fail over. The caller asks again.
	Wait
)

// Start is the answer to one look. Rule is the name of the rule in the design, for the log.
type Start struct {
	Rule string
	Way  Way
	Pod  string
}

// Decide says how the pod starts. mayWait is false when the time for Wait is over.
func Decide(v *View, mayWait bool) Start {
	parked := Start{Rule: "R5", Way: Park, Pod: v.parkAt()}
	if named := v.peer(v.Named); named != nil && named.leads() {
		return Start{Rule: "R1", Way: Follow, Pod: named.Name}
	}
	if v.Named != v.Self {
		if master := v.onlyMaster(); master != "" {
			return Start{Rule: "R2", Way: Follow, Pod: master}
		}
		return parked
	}
	if v.any((*Peer).hasData) {
		if mayWait {
			return Start{Rule: "R3", Way: Wait}
		}
		return parked
	}
	if len(v.Peers) > 0 && v.allEmpty() {
		return Start{Rule: "R4", Way: Lead}
	}
	return parked
}

// onlyMaster returns the one pod that says it is a master and has keys or replicas, "" when there are none or several.
func (v *View) onlyMaster() string {
	found := ""
	for i := range v.Peers {
		p := &v.Peers[i]
		if !p.leads() || (p.Keys == 0 && p.Replicas == 0) {
			continue
		}
		if found != "" {
			return ""
		}
		found = p.Name
	}
	return found
}

// parkAt returns the pod that a parked one points at: one with data, else the lowest other number. An empty pod
// loses nothing by that.
func (v *View) parkAt() string {
	if best := v.mostData(); best != nil {
		return best.Name
	}
	lowest := ""
	number := 0
	for _, p := range v.Peers {
		if lowest == "" || p.Number < number {
			lowest, number = p.Name, p.Number
		}
	}
	return lowest
}

// mostData returns the pod to take when data must be kept, nil when no pod with data can be read. Offsets are
// compared only between pods with a common history, else the number of keys decides, then the lower number.
func (v *View) mostData() *Peer {
	var best *Peer
	pods := v.pods()
	for i := range pods {
		p := &pods[i]
		if p.hasData() && !p.Busy && (best == nil || p.moreThan(best)) {
			best = p
		}
	}
	return best
}

func (p *Peer) moreThan(other *Peer) bool {
	if p.Master != other.Master {
		return p.Master
	}
	common := slices.ContainsFunc(p.IDs, func(id string) bool { return slices.Contains(other.IDs, id) })
	if common && p.Offset != other.Offset {
		return p.Offset > other.Offset
	}
	if !common && p.Keys != other.Keys {
		return p.Keys > other.Keys
	}
	return p.Number < other.Number
}
