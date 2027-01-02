package redis

import (
	"errors"
	"testing"
	"time"

	redisservice "github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
)

const readerHost = "10.0.0.98"

func TestReportUnmanagedReplica(t *testing.T) {
	linked := redisservice.SentinelReplicaState{Host: goneHost, MasterHost: "10.0.0.10"}
	reader := linked
	reader.NeverMaster = true
	for name, tc := range map[string]struct {
		extra  redisservice.SentinelReplicaState
		change func(t *testing.T, f *goneFixture)
		want   []UnmanagedReplica
		held   []string
	}{
		"priority above 0": {extra: linked, want: []UnmanagedReplica{{Host: goneHost, MayLead: true}}},
		"priority 0":       {extra: reader, want: []UnmanagedReplica{{Host: goneHost}}},
		"the link is down": {extra: redisservice.SentinelReplicaState{Host: goneHost, NeverMaster: true}, want: []UnmanagedReplica{{Host: goneHost}}},
		"a dead one":       {extra: down(time.Second), want: []UnmanagedReplica{}},
		"a cache of other set": {extra: linked, want: []UnmanagedReplica{}, held: []string{goneHost}, change: func(t *testing.T, f *goneFixture) {
			t.Helper()
			f.addPod(t, "other", map[string]string{"redis_setup_type": "replication"})
		}},
		"cannot tell": {extra: reader, want: []UnmanagedReplica{{Host: goneHost, Unsure: true}}, change: changesNothing["other namespaces may not be listed"].change},
		"the Sentinels differ, the last is worse": {extra: reader, want: []UnmanagedReplica{{Host: goneHost, MayLead: true}}, change: func(_ *testing.T, f *goneFixture) {
			f.states[goneSentinels[2]] = liveReplicas(linked)
		}},
		"the Sentinels differ, the first is worse": {extra: reader, want: []UnmanagedReplica{{Host: goneHost, MayLead: true}}, change: func(_ *testing.T, f *goneFixture) {
			f.states[goneSentinels[0]] = liveReplicas(linked)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newGoneFixture(t, tc.extra)
			if tc.held == nil {
				tc.held = []string{}
			}
			if tc.change != nil {
				tc.change(t, f)
			}
			require.NoError(t, f.check())
			require.Equal(t, tc.want, f.unmanaged)
			require.Empty(t, f.resets)
			require.Equal(t, tc.held, f.connected)
		})
	}
}

func TestReportUnmanagedReplicaNotChecked(t *testing.T) {
	f := newGoneFixture(t, redisservice.SentinelReplicaState{Host: goneHost})
	f.masters[goneSentinels[1]]["flags"] = "master,failover_in_progress"
	require.NoError(t, f.check())
	require.Nil(t, f.unmanaged)

	f = newGoneFixture(t, redisservice.SentinelReplicaState{Host: goneHost})
	f.k8s.PrependReactor("list", "pods", func(a k8stesting.Action) (bool, runtime.Object, error) {
		return a.GetNamespace() == "", nil, errors.New("apiserver timeout")
	})
	require.Error(t, f.check())
	require.Nil(t, f.unmanaged)
}

// Resets for another entry must not hide the unmanaged one, whether they work or not.
func TestReportUnmanagedReplicaBesideAReset(t *testing.T) {
	want := []UnmanagedReplica{{Host: readerHost}}
	for name, tc := range map[string]struct {
		change  func(m *mixUp)
		resets  int
		wantErr bool
	}{
		"all are reset":             {resets: 3, change: func(*mixUp) {}},
		"a reset fails":             {resets: 3, wantErr: true, change: func(m *mixUp) { m.onReset = func(string) error { return errors.New("i/o timeout") } }},
		"the master cannot be read": {wantErr: true, change: func(m *mixUp) { m.readErr["10.0.0.10"] = errors.New("i/o timeout") }},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMixUp(t)
			for _, host := range goneSentinels {
				m.states[host] = append(m.states[host], redisservice.SentinelReplicaState{Host: readerHost, NeverMaster: true})
			}
			tc.change(m)
			require.Equal(t, tc.wantErr, m.check() != nil)
			require.Len(t, m.resets, tc.resets)
			require.Equal(t, want, m.unmanaged)
		})
	}
	t.Run("one Sentinel is reset for a dead address", func(t *testing.T) {
		f := newGoneFixture(t, down(2*time.Minute))
		for _, host := range goneSentinels {
			f.states[host] = append(f.states[host], redisservice.SentinelReplicaState{Host: readerHost, NeverMaster: true})
		}
		require.NoError(t, f.check())
		require.Len(t, f.resets, 1)
		require.Equal(t, want, f.unmanaged)
	})
}
