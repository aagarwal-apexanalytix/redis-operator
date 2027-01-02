package startguard

import (
	"strings"
	"time"
)

const (
	// aloneLimit is how long a pod that sees nobody stays parked, while DNS says that there is no other pod. Without DNS,
	// or when DNS has an address of another pod, it is probably cut off itself and never leads.
	aloneLimit = 10 * time.Minute
	// turn keeps the helpers of two pods apart: each number acts that much later than the one before.
	turn = 30 * time.Second
	// alarmAfter is when a parked set without a master is reported.
	alarmAfter = time.Minute
)

const (
	seesNobody = "this pod sees no other pod and no Sentinel, it stays parked"
	noNames    = "this pod sees no other pod and no Sentinel, and DNS does not answer or did not a short time ago: it waits and does not " +
		"become the master, the 10 minutes start when DNS is back"
	unsure = "this pod sees no other pod and no Sentinel, and DNS does not say of each other pod whether it exists: it waits and does " +
		"not become the master. Check DNS, and ask each cache pod for its role and its keys"
)

// Names is how DNS works, as far as a pod that sees nobody can tell.
type Names int

const (
	NamesWork Names = iota
	// NamesAway is set when no lookup had an answer for a while, NamesBack for the 10 minutes after that.
	NamesAway
	NamesBack
	// NamesHalf is like NamesAway, but DNS answers a part of the questions, for example nothing about IPv6.
	NamesHalf
)

func listed(pods []string) string {
	return "DNS still lists other cache pods (" + strings.Join(pods, ", ") + "), but none answers: this pod is probably cut off. It waits " +
		"for a person and does not become the master. Delete and restart no cache pod, check the nodes, the network and DNS, and ask " +
		"each cache pod for its role and its keys. The steps are in the guide, Start Guard, 'When a pod waits for a person'"
}

// Limit is how long a pod stays parked before its helper acts: longer than a normal failover can take.
func Limit(downAfter, failoverTimeout time.Duration) time.Duration {
	return 20*time.Second + downAfter + 20*time.Second + 2*failoverTimeout + 15*time.Second
}

// Act is what the helper of a parked pod does next.
type Act int

const (
	// Stay asks again later.
	Stay Act = iota
	// Ask asks a Sentinel for a failover: it has a pod with data to choose.
	Ask
	// Promote makes Step.Pod the master.
	Promote
)

// Step is the answer to one look of the helper. Alarm is "" when there is nothing to report.
type Step struct {
	Act   Act
	Pod   string
	Alarm string
}

// Parked is the state that the helper keeps between two looks.
type Parked struct {
	// For is how long the set has no master, Limit when the helper may act.
	For, Limit time.Duration
	// Alone is how long no other pod and no Sentinel answers, Unled when a master was last seen.
	Alone, Unled time.Duration
	// Able is the part of Alone that counts for a promotion, Names and Listed are why it is shorter: how DNS works, and
	// the other pods that it had an address for a moment ago.
	Able   time.Duration
	Names  Names
	Listed []string
	// Blind is set when a look a moment ago had no answer at all.
	Blind bool
	// Asked is how long ago a Sentinel was asked for a failover, 0 when it was not. Refused is true when it said no.
	Asked   time.Duration
	Refused bool
	// FailoverTimeout is how long a failover that was asked for may take.
	FailoverTimeout time.Duration
}

// Next says what the helper of a parked pod does. The pod itself is empty.
func Next(v *View, s Parked) Step {
	if v.any((*Peer).leads) {
		return Step{} // the set has a master, the operator or Sentinel links this pod
	}
	alarm := ""
	if master := v.reached(); master != "" && s.Unled >= alarmAfter {
		return Step{Alarm: "the Sentinels reach the master " + master + " but this pod does not, it stays parked"}
	}
	if s.Unled >= alarmAfter {
		alarm = "the set has no master, this pod is parked"
	}
	if v.blind() {
		return alone(v, s, alarm)
	}
	if v.Failover || s.Blind || s.For < s.Limit+time.Duration(v.Number)*turn {
		return Step{Alarm: alarm}
	}
	if best := v.mostData(); best != nil {
		return keepData(v, s, best.Name, alarm)
	}
	return takeEmpty(v, alarm)
}

// keepData leaves the choice to Sentinel when it can make one.
func keepData(v *View, s Parked, best, alarm string) Step {
	if v.Majority && !s.gaveUpOnSentinel() {
		return Step{Act: askOnce(s), Alarm: alarm}
	}
	return Step{Act: Promote, Pod: best, Alarm: alarm}
}

func takeEmpty(v *View, alarm string) Step {
	if v.any((*Peer).loads) {
		return Step{Alarm: alarm} // it loads or copies, so it can have data in a moment
	}
	if silent := v.silent(); silent != "" {
		alarm = "an empty pod is promoted while pod " + silent + " is silent: data that only that pod has is lost"
	}
	return Step{Act: Promote, Pod: v.emptyChoice(), Alarm: alarm}
}

func alone(v *View, s Parked, alarm string) Step {
	if s.Alone < alarmAfter {
		return Step{Alarm: alarm}
	}
	if v.Gone && s.Able >= aloneLimit {
		return Step{Act: Promote, Pod: v.Self, Alarm: "this pod sees nobody for 10 minutes, DNS knows no other pod, and it becomes an empty master"}
	}
	return Step{Alarm: s.lonely()}
}

func (s Parked) lonely() string {
	switch {
	case s.Names == NamesAway:
		return noNames
	case s.Names == NamesHalf:
		return unsure
	case len(s.Listed) > 0:
		return listed(s.Listed)
	case s.Names == NamesBack:
		return noNames
	case s.Able >= aloneLimit+alarmAfter:
		return unsure
	}
	return seesNobody
}

func (s Parked) gaveUpOnSentinel() bool {
	return s.Refused || (s.Asked > 0 && s.Asked >= s.FailoverTimeout)
}

func askOnce(s Parked) Act {
	if s.Asked > 0 {
		return Stay
	}
	return Ask
}

func (v *View) silent() string {
	for _, p := range v.Peers {
		if !p.Answered {
			return p.Name
		}
	}
	return ""
}

// emptyChoice returns the pod that the Sentinels name when it answers, because they accept that one at once, else
// the lowest number that answers. This pod counts too.
func (v *View) emptyChoice() string {
	if named := v.peer(v.Named); v.Named != "" && (v.Named == v.Self || (named != nil && named.Answered)) {
		return v.Named
	}
	name, number := v.Self, v.Number
	for _, p := range v.Peers {
		if p.Answered && (name == "" || p.Number < number) {
			name, number = p.Name, p.Number
		}
	}
	return name
}
