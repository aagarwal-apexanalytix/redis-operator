package startguard

import (
	"slices"
	"time"
)

const (
	// gapLimit is how long nobody may look, or be heard, before a wait starts again.
	gapLimit = 15 * time.Second
	// steadyFor is how long each look must have had an answer before the helper acts.
	steadyFor = 10 * time.Second
)

// waits are the clocks of a helper. Time in which nobody answers, or in which the helper did not look, says nothing
// about the master: it must not count as silence of the master.
type waits struct {
	// since is the start of the wait for a master. asked is when a Sentinel was asked for a failover, refused that it
	// said no.
	since, asked time.Time
	refused      bool
	// unled is the last look with a master. Only the alarm uses it, a gap does not change it.
	unled time.Time
	// looked is the last look, blind the last one without any answer, heard the last one with an answer.
	looked, blind, heard time.Time
	// alone is since when nobody answers although the helper looks, for the alarm. able is the same for the promotion:
	// it starts again when DNS comes back, because the other pods can need a while until they are found, and with each
	// address of another pod, because that pod is probably alive. named is the last look with an answer of DNS, back
	// when it came after a gap.
	alone, able, named, back time.Time
	// half is the last look in which DNS answered only a part of the questions about a name.
	half time.Time
	// listed is when DNS had an address last, for each other pod.
	listed map[string]time.Time
}

// blind is true when no other pod and no Sentinel answers.
func (v *View) blind() bool { return v.Sentinels == 0 && !v.any((*Peer).answers) }

func (w *waits) restart(now time.Time) { w.since, w.asked, w.refused = now, time.Time{}, false }

// count is called after each look.
func (w *waits) count(view *View, now time.Time) {
	if w.looked.IsZero() {
		w.unled, w.heard, w.named = now, now, now
		w.alone, w.able = now, now
	} else if now.Sub(w.looked) > gapLimit {
		w.alone, w.able = now, now // the node was frozen, or the helper was busy
	}
	w.looked = now
	w.countNames(view, now)
	if view.anyPod((*Peer).leads) {
		w.unled = now
		w.restart(now)
	} else if view.reached() != "" {
		w.restart(now) // unled stays: a pod that cannot reach its master is worth an alarm
	}
	if view.blind() {
		w.blind = now
		return
	}
	switch gap := now.Sub(w.heard); {
	case gap > gapLimit:
		w.restart(now)
	case !w.blind.Before(w.heard):
		w.since = w.since.Add(gap)
	}
	w.heard, w.alone, w.able = now, now, now
}

func (w *waits) countNames(view *View, now time.Time) {
	if view.Half && view.Names {
		w.half = now
	}
	if !view.Names {
		return
	}
	if now.Sub(w.named) > gapLimit {
		w.able, w.back = now, now
	}
	w.named = now
	for _, pod := range view.Listed {
		if w.listed == nil {
			w.listed = map[string]time.Time{}
		}
		w.able, w.listed[pod] = now, now
	}
}

// stillListed are the pods that DNS had an address for in the last minute. Two DNS servers can differ for a while: the
// alarm must not change with each answer.
func (w *waits) stillListed(now time.Time) []string {
	var pods []string
	for pod, last := range w.listed {
		if now.Sub(last) < alarmAfter {
			pods = append(pods, pod)
		}
	}
	slices.Sort(pods)
	return pods
}

func (w *waits) names(now time.Time) Names {
	switch {
	case now.Sub(w.named) > gapLimit && !w.half.IsZero() && now.Sub(w.half) <= gapLimit:
		return NamesHalf
	case now.Sub(w.named) > gapLimit:
		return NamesAway
	case !w.back.IsZero() && now.Sub(w.back) < aloneLimit:
		return NamesBack
	}
	return NamesWork
}

func (w *waits) state(now time.Time) Parked {
	state := Parked{
		For: now.Sub(w.since), Alone: now.Sub(w.alone), Able: now.Sub(w.able), Names: w.names(now), Listed: w.stillListed(now), Unled: now.Sub(w.unled),
		Blind: now.Sub(w.blind) < steadyFor, Refused: w.refused,
	}
	if !w.asked.IsZero() {
		state.Asked = max(now.Sub(w.asked), time.Nanosecond)
	}
	return state
}
