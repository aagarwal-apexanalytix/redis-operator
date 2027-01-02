package redis

import (
	"cmp"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"
)

const (
	// rolloutNear is how far a copy may be behind when another copy is renewed: the master still has everything.
	rolloutNear = 1 << 20
	// rolloutLevel is how far a copy may be behind when the master changes: Sentinel does not wait for the copy.
	rolloutLevel = 64 << 10
	// rolloutQuiet is the longest time without news from the master. It pings its copies every 10 s.
	rolloutQuiet = 20 * time.Second
	// rolloutBroken is how long a pod must be broken before it is renewed without the full check.
	rolloutBroken = time.Minute
)

// RolloutAction is what a safe rollout does next.
type RolloutAction int

const (
	// RolloutWait changes nothing. The step has the reason.
	RolloutWait RolloutAction = iota
	// RolloutDone means that every pod has the wanted template.
	RolloutDone
	// RolloutDelete renews one pod.
	RolloutDelete
	// RolloutFailover moves the master to a renewed pod. Every copy is level in this look.
	RolloutFailover
)

// RolloutStep (FORK) is the next step of a safe rollout. UID is that of the pod that was checked: a pod with another one
// must not be deleted.
type RolloutStep struct {
	Action RolloutAction
	Pod    string
	UID    types.UID
	Reason string
	// Alarm is something that a person should know although the rollout goes on.
	Alarm string
}

// rolloutPod is one pod of the set at one look.
type rolloutPod struct {
	PodState
	Old     bool // it has an older template than the wanted one
	Ready   bool
	Broken  time.Duration // since when it is not Ready or gives no answer
	Size    int           // the size of the set that its start guard knows
	Labeled bool          // it has the master label, by which the service of the master finds it
	Follows string        // the name of the pod that it copies from
	Out     bool          // it is proven that Redis does not run in it
}

// rolloutSentinel is what one Sentinel says about the set.
type rolloutSentinel struct {
	Name    string
	Read    bool
	Tilt    bool
	Healthy bool     // it gives the master no other flag than that, so no failover runs
	Master  string   // the name of the pod
	Up      []string // the other pods that it sees up
	// RunIDs holds by pod which process it has reached last. The view of a process that is gone can still say "up".
	RunIDs map[string]string
}

// rolloutView is one look at the set.
type rolloutView struct {
	Size             int
	Pods             []rolloutPod
	SentinelSize     int // as configured
	Sentinels        []rolloutSentinel
	SentinelsRolling bool
}

func wait(format string, args ...any) *RolloutStep {
	return &RolloutStep{Reason: fmt.Sprintf(format, args...)}
}

// next decides by state and never by the time that has passed. Copies come first, the master is the last one: when only
// the master is old, it becomes a copy by a failover, and is renewed like one.
func (v *rolloutView) next() RolloutStep {
	if !slices.ContainsFunc(v.Pods, func(pod rolloutPod) bool { return pod.Old }) {
		return RolloutStep{Action: RolloutDone}
	}
	if stop := v.checkAccess(); stop != nil {
		return *stop
	}
	master, alarm, stop := v.agreedMaster()
	for _, check := range []func(*rolloutPod) *RolloutStep{v.checkSet, v.checkMaster, v.checkRenewed, v.checkOld} {
		if stop != nil {
			break
		}
		stop = check(master)
	}
	if stop == nil {
		stop = v.renew(master)
	}
	stop.Alarm = alarm
	return *stop
}

// checkAccess names a password or a CA that was changed in its Secret. The pods of both sides then do not reach each other,
// so a pod that is renewed gets no copy. It comes first: the Sentinels often have the same CA and do not answer either.
func (v *rolloutView) checkAccess() *RolloutStep {
	for i := range v.Pods {
		switch pod := &v.Pods[i]; {
		case pod.Refused:
			return wait("%s refuses the password and can hold data: the password was changed", pod.Pod.Name)
		case pod.Untrusted:
			return wait("the certificate of %s does not fit the CA in the Secret and it can hold data: the CA was changed", pod.Pod.Name)
		}
	}
	return nil
}

// agreedMaster returns the pod that a majority of the configured Sentinels names. Each one that answers must agree.
func (v *rolloutView) agreedMaster() (master *rolloutPod, alarm string, stop *RolloutStep) {
	if v.SentinelsRolling {
		return nil, "", wait("the Sentinels are being renewed")
	}
	name, agree, stop := v.namedMaster()
	if stop != nil {
		return nil, "", stop
	}
	if agree < v.SentinelSize/2+1 {
		return nil, "", wait("only %d of %d Sentinels answer", agree, v.SentinelSize)
	}
	if agree < v.SentinelSize {
		alarm = fmt.Sprintf("only %d of %d Sentinels answer", agree, v.SentinelSize)
	}
	if at := slices.IndexFunc(v.Pods, func(pod rolloutPod) bool { return pod.Pod.Name == name }); at >= 0 {
		return &v.Pods[at], alarm, nil
	}
	return nil, alarm, wait("the master %s is no pod of the set", name)
}

// namedMaster returns the name that every Sentinel gives that answers, and how many those are.
func (v *rolloutView) namedMaster() (name string, agree int, stop *RolloutStep) {
	for _, sentinel := range v.Sentinels {
		if !sentinel.Read {
			continue
		}
		if sentinel.Tilt {
			return "", 0, wait("the Sentinel %s is in tilt", sentinel.Name)
		}
		if !sentinel.Healthy || sentinel.Master == "" || agree > 0 && name != sentinel.Master {
			return "", 0, wait("the Sentinels do not agree on a healthy master")
		}
		name = sentinel.Master
		agree++
	}
	return name, agree, nil
}

// checkSet wants every pod and none of them leaving. An old pod can know another size: it learns the new one only by being
// renewed, and until then checkOld wants every pod whole.
func (v *rolloutView) checkSet(*rolloutPod) *RolloutStep {
	if len(v.Pods) != v.Size {
		return wait("the set has %d of %d pods", len(v.Pods), v.Size)
	}
	for i := range v.Pods {
		switch pod := &v.Pods[i]; {
		case pod.Pod.DeletionTimestamp != nil:
			return wait("%s is being deleted", pod.Pod.Name)
		case !pod.Old && pod.Size != v.Size:
			return wait("the renewed pod %s knows %d pods, wanted are %d", pod.Pod.Name, pod.Size, v.Size)
		}
	}
	return nil
}

// checkMaster wants one master that has the label: clients of its service must not lose it with the pod that goes.
func (v *rolloutView) checkMaster(master *rolloutPod) *RolloutStep {
	if !master.leads() || !master.Ready {
		return wait("%s is named as the master and does not answer as one", master.Pod.Name)
	}
	for i := range v.Pods {
		pod := &v.Pods[i]
		if pod != master && pod.Master {
			return wait("%s and %s are both master", master.Pod.Name, pod.Pod.Name)
		}
		if pod.Labeled != (pod == master) {
			return wait("the service of the master does not lead to %s only", master.Pod.Name)
		}
	}
	if !v.seenUp(master, master) {
		return wait("a Sentinel did not reach the present process of the master %s yet", master.Pod.Name)
	}
	return nil
}

// checkRenewed stops after the first renewed pod that does not get well. So a bad template costs one copy.
func (v *rolloutView) checkRenewed(master *rolloutPod) *RolloutStep {
	for i := range v.Pods {
		if pod := &v.Pods[i]; !pod.Old {
			if reason := v.notWhole(pod, master); reason != "" {
				return wait("the renewed pod %s is not whole: %s", pod.Pod.Name, reason)
			}
		}
	}
	return nil
}

// checkOld lets a broken pod go first, when it is proven that nothing is lost with it. Another broken pod does not hold
// it back, else two would wait for each other.
func (v *rolloutView) checkOld(master *rolloutPod) *RolloutStep {
	waits := (*RolloutStep)(nil)
	for _, pod := range v.oldCopies(master) {
		reason := v.notWhole(pod, master)
		if reason == "" {
			continue
		}
		if pod.Broken >= rolloutBroken && v.sameSize() && v.nothingLost(master) {
			return renewed(pod, "it is broken")
		}
		waits = wait("%s is not whole: %s", pod.Pod.Name, reason)
	}
	return waits
}

// sameSize is false while the size of the set changes: a pod that knows an old size can take a part of the set for all.
func (v *rolloutView) sameSize() bool {
	return !slices.ContainsFunc(v.Pods, func(pod rolloutPod) bool { return pod.Size != v.Size })
}

func (v *rolloutView) renew(master *rolloutPod) *RolloutStep {
	if old := v.oldCopies(master); len(old) > 0 {
		return renewed(old[0], "every pod is whole")
	}
	for i := range v.Pods {
		if pod := &v.Pods[i]; pod != master && behind(pod, master) > rolloutLevel {
			return wait("%s is not level with the master", pod.Pod.Name)
		}
	}
	return &RolloutStep{Action: RolloutFailover, Pod: master.Pod.Name, UID: master.Pod.UID, Reason: "only the master is old"}
}

func renewed(pod *rolloutPod, reason string) *RolloutStep {
	return &RolloutStep{Action: RolloutDelete, Pod: pod.Pod.Name, UID: pod.Pod.UID, Reason: reason}
}

// oldCopies returns the copies with an older template, the one with the highest number first.
func (v *rolloutView) oldCopies(master *rolloutPod) (old []*rolloutPod) {
	for i := range v.Pods {
		if pod := &v.Pods[i]; pod.Old && pod != master {
			old = append(old, pod)
		}
	}
	slices.SortFunc(old, func(a, b *rolloutPod) int { return cmp.Compare(ordinal(b.Pod.Name), ordinal(a.Pod.Name)) })
	return old
}

func ordinal(pod string) int {
	number, _ := strconv.Atoi(pod[strings.LastIndex(pod, "-")+1:])
	return number
}

// notWhole says why the set cannot do with this pod yet, "" when it can.
func (v *rolloutView) notWhole(pod, master *rolloutPod) string {
	switch {
	case !pod.Ready:
		return "it is not Ready"
	case !pod.Read:
		return "its data cannot be read"
	case !v.seenUp(pod, master):
		return "a Sentinel does not see its present process up"
	case pod == master:
		return ""
	}
	return notFollowing(pod, master)
}

func notFollowing(pod, master *rolloutPod) string {
	switch {
	case !pod.Linked || pod.Busy:
		return "its link to the master is not up"
	case pod.Follows != master.Pod.Name:
		return "it copies from another server than the master"
	case pod.Silence > rolloutQuiet:
		return "it has no news from the master"
	case behind(pod, master) > rolloutNear:
		return "it did not catch up with the master"
	case master.Keys > 0 && pod.Keys == 0:
		return "it has no keys and the master has"
	}
	return ""
}

// seenUp wants the run id too: with a high downAfterMilliseconds a pod is back before a Sentinel marks it as down.
func (v *rolloutView) seenUp(pod, master *rolloutPod) bool {
	return pod.RunID != "" && !slices.ContainsFunc(v.Sentinels, func(sentinel rolloutSentinel) bool {
		return sentinel.Read && (sentinel.RunIDs[pod.Pod.Name] != pod.RunID || pod != master && !slices.Contains(sentinel.Up, pod.Pod.Name))
	})
}

// behind compares offsets of one history only. Without a common one the pod is as far behind as it can be.
func behind(pod, master *rolloutPod) int64 {
	if len(pod.IDs) == 0 || len(master.IDs) == 0 || pod.IDs[0] != master.IDs[0] {
		return 1 << 62
	}
	return max(master.Offset-pod.Offset, 0)
}

// nothingLost holds when the master has the data, or when it is proven that no pod has any, the broken one included.
func (v *rolloutView) nothingLost(master *rolloutPod) bool {
	return master.Keys > 0 || !slices.ContainsFunc(v.Pods, func(pod rolloutPod) bool {
		return pod.Pod.Name != master.Pod.Name && !pod.holdsNothing()
	})
}

func (p *rolloutPod) holdsNothing() bool {
	return p.emptyReplica() || !p.Read && p.Keys == 0 && (p.OfEmptySet || p.Out)
}
