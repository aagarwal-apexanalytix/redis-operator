package redis

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// oldSet returns a healthy set of three with pod 0 as the master, in which every pod has the old template.
func oldSet() *rolloutView {
	view := &rolloutView{Size: 3, SentinelSize: 3}
	for i := range 3 {
		pod := rolloutPod{Old: true, Ready: true, Size: 3, Labeled: i == 0}
		pod.Pod.Name, pod.Pod.UID = "cache-"+strconv.Itoa(i), types.UID("uid-"+strconv.Itoa(i))
		pod.Read, pod.Keys, pod.Offset, pod.IDs = true, 500, 10<<20, []string{"history"}
		pod.Master, pod.Linked = i == 0, i != 0
		view.Pods = append(view.Pods, pod)
		view.Sentinels = append(view.Sentinels, rolloutSentinel{
			Name: "sentinel-" + strconv.Itoa(i), Read: true, Healthy: true, Master: "cache-0", Up: []string{"cache-1", "cache-2"},
		})
	}
	return view
}

func TestSafeRolloutOrder(t *testing.T) {
	view := oldSet()
	step := view.next()
	assert.Equal(t, RolloutStep{Action: RolloutDelete, Pod: "cache-2", UID: "uid-2", Reason: "every pod is whole"}, step)

	view.Pods[2].Old = false
	assert.Equal(t, "cache-1", view.next().Pod, "the next copy")

	view.Pods[1].Old = false
	step = view.next()
	assert.Equal(t, RolloutFailover, step.Action, "only the master is old: it is never deleted as the master")
	assert.Equal(t, "cache-0", step.Pod)

	view.Pods[0].Master, view.Pods[0].Linked, view.Pods[0].Labeled = false, true, false
	view.Pods[2].Master, view.Pods[2].Linked, view.Pods[2].Labeled = true, false, true
	for i := range view.Sentinels {
		view.Sentinels[i].Master, view.Sentinels[i].Up = "cache-2", []string{"cache-0", "cache-1"}
	}
	step = view.next()
	assert.Equal(t, RolloutDelete, step.Action)
	assert.Equal(t, "cache-0", step.Pod, "the old master is the last one")

	view.Pods[0].Old = false
	assert.Equal(t, RolloutDone, view.next().Action)
}

func TestSafeRolloutWaits(t *testing.T) {
	onlyMasterOld := func(v *rolloutView) { v.Pods[1].Old, v.Pods[2].Old = false, false }
	now := metav1.Now()
	tests := map[string]struct {
		change func(*rolloutView)
		reason string
	}{
		"a pod is missing":                   {func(v *rolloutView) { v.Pods = v.Pods[:2] }, "2 of 3 pods"},
		"a pod is leaving":                   {func(v *rolloutView) { v.Pods[1].Pod.DeletionTimestamp = &now }, "being deleted"},
		"the size changes too":               {func(v *rolloutView) { v.Size = 2; v.Pods = v.Pods[:2] }, "clusterSize changes"},
		"a pod refuses the password":         {func(v *rolloutView) { v.Pods[1].Refused, v.Pods[1].Read = true, false }, "refuses the password"},
		"the Sentinels are renewed":          {func(v *rolloutView) { v.SentinelsRolling = true }, "being renewed"},
		"one of three Sentinels answers":     {func(v *rolloutView) { v.Sentinels[0].Read, v.Sentinels[1].Read = false, false }, "only 1 of 3"},
		"a Sentinel is in tilt":              {func(v *rolloutView) { v.Sentinels[2].Tilt = true }, "tilt"},
		"a failover runs":                    {func(v *rolloutView) { v.Sentinels[2].Healthy = false }, "do not agree"},
		"a Sentinel names another master":    {func(v *rolloutView) { v.Sentinels[2].Master = "cache-1" }, "do not agree"},
		"the master is a foreign pod":        {func(v *rolloutView) { renameMaster(v, "other-0") }, "no pod of the set"},
		"the master does not answer":         {func(v *rolloutView) { v.Pods[0].Read = false }, "does not answer as one"},
		"two masters":                        {func(v *rolloutView) { v.Pods[1].Master = true }, "both master"},
		"the master has no label":            {func(v *rolloutView) { v.Pods[0].Labeled = false }, "service of the master"},
		"the old master still has a label":   {func(v *rolloutView) { v.Pods[1].Labeled = true }, "service of the master"},
		"a renewed pod is not Ready":         {func(v *rolloutView) { v.Pods[2].Old, v.Pods[2].Ready = false, false }, "renewed pod cache-2"},
		"a renewed pod has no keys":          {func(v *rolloutView) { v.Pods[2].Old, v.Pods[2].Keys = false, 0 }, "no keys"},
		"a Sentinel sees a renewed pod down": {func(v *rolloutView) { v.Pods[2].Old, v.Sentinels[1].Up = false, []string{"cache-1"} }, "does not see it up"},
		"a copy has no link":                 {func(v *rolloutView) { v.Pods[1].Linked = false }, "link"},
		"a copy takes a full copy":           {func(v *rolloutView) { v.Pods[1].Busy = true }, "link"},
		"a copy has no news":                 {func(v *rolloutView) { v.Pods[1].Silence = 21 * time.Second }, "no news"},
		"a copy is far behind":               {func(v *rolloutView) { v.Pods[1].Offset -= 1<<20 + 1 }, "catch up"},
		"a copy has another history":         {func(v *rolloutView) { v.Pods[1].IDs = []string{"other", "history"} }, "catch up"},
		"a copy is not level at the switch":  {func(v *rolloutView) { onlyMasterOld(v); v.Pods[1].Offset -= 64<<10 + 1 }, "not level"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			view := oldSet()
			tt.change(view)
			step := view.next()
			assert.Equal(t, RolloutWait, step.Action)
			assert.Contains(t, step.Reason, tt.reason)
		})
	}
}

func renameMaster(v *rolloutView, name string) {
	for i := range v.Sentinels {
		v.Sentinels[i].Master = name
	}
}

func TestSafeRolloutGoesOnWithAMajority(t *testing.T) {
	view := oldSet()
	view.Sentinels[1] = rolloutSentinel{Name: "sentinel-1"}
	step := view.next()
	assert.Equal(t, RolloutDelete, step.Action)
	assert.Equal(t, "only 2 of 3 Sentinels answer", step.Alarm)
}

func TestSafeRolloutBrokenPods(t *testing.T) {
	broken := func(v *rolloutView, at int, since time.Duration) {
		v.Pods[at].Ready, v.Pods[at].Read, v.Pods[at].Linked, v.Pods[at].Broken = false, false, false, since
	}
	empty := func(v *rolloutView) {
		for i := range v.Pods {
			v.Pods[i].Keys = 0
		}
	}
	tests := map[string]struct {
		change func(*rolloutView)
		pod    string // "" when nothing may be deleted
	}{
		"long enough":             {func(v *rolloutView) { broken(v, 1, time.Minute) }, "cache-1"},
		"not long enough":         {func(v *rolloutView) { broken(v, 1, time.Minute-time.Second) }, ""},
		"two do not block":        {func(v *rolloutView) { broken(v, 1, time.Hour); broken(v, 2, time.Hour) }, "cache-2"},
		"one of two long enough":  {func(v *rolloutView) { broken(v, 1, time.Hour); broken(v, 2, 0) }, "cache-1"},
		"the whole set is empty":  {func(v *rolloutView) { broken(v, 1, time.Hour); empty(v) }, "cache-1"},
		"only a copy has keys":    {func(v *rolloutView) { broken(v, 1, time.Hour); empty(v); v.Pods[2].Keys = 5 }, ""},
		"it refuses the password": {func(v *rolloutView) { broken(v, 1, time.Hour); v.Pods[1].Refused = true }, ""},
		"it has the new template": {func(v *rolloutView) { broken(v, 1, time.Hour); v.Pods[1].Old = false }, ""},
		"another one is renewed":  {func(v *rolloutView) { broken(v, 1, time.Hour); broken(v, 2, 0); v.Pods[2].Old = false }, ""},
		"it is the master":        {func(v *rolloutView) { broken(v, 0, time.Hour) }, ""},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			view := oldSet()
			tt.change(view)
			step := view.next()
			assert.Equal(t, tt.pod, step.Pod)
			assert.Equal(t, tt.pod != "", step.Action == RolloutDelete, step.Reason)
		})
	}
}
