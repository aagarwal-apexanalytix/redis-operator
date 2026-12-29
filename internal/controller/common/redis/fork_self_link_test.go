package redis

import (
	"context"
	"errors"
	"testing"

	redisservice "github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/require"
)

const promotedPod = "10.0.0.11"

func (s *goneSentinel) StopReplication(context.Context) error {
	s.f.stopped = append(s.f.stopped, s.host)
	return s.f.stopErr
}

func (s *goneSentinel) SentinelMasterHost(context.Context, string) (string, error) {
	if s.f.promoted[s.host] == "" {
		return "", errors.New("i/o timeout")
	}
	return s.f.promoted[s.host], nil
}

func selfLink(upstream string) redisservice.DataState {
	return redisservice.DataState{Keys: 500, Upstream: upstream, IDs: []string{"new", "old"}}
}

func vote(host, epoch, flags string) map[string]string {
	return map[string]string{"ip": host, "config-epoch": epoch, "flags": flags}
}

// openFailover is what the Sentinel that leads says: the former address, with the new epoch from the promotion on.
func openFailover(state, epoch string) map[string]string {
	fields := vote(lostMaster, epoch, "s_down,o_down,master,failover_in_progress")
	fields["failover-state"] = state
	return fields
}

// startSelfLink is the state after the first Sentinel, which lists the pod twice, promoted it: its failover from the
// lost master is still open, the others follow, and the lost master is back without data.
func startSelfLink(t *testing.T) (*goneFixture, func() error) {
	t.Helper()
	f := newGoneFixture(t, redisservice.SentinelReplicaState{Host: promotedPod})
	rr, _ := newReplicationFixture(lostMaster, promotedPod, "10.0.0.12")
	voters, err := StandaloneSentinelVoters(t.Context(), f.k8s, f.rs)
	require.NoError(t, err)
	look := func() error {
		_, _, err := f.h.WatchMaster(t.Context(), rr, voters)
		return err
	}
	f.data[lostMaster] = redisservice.DataState{Master: true, Keys: 500, IDs: []string{"old"}}
	require.NoError(t, look(), "the operator knows the history of the set")
	require.Empty(t, f.stopped)
	f.data[lostMaster] = redisservice.DataState{Master: true, IDs: []string{"empty"}}
	f.data[promotedPod] = selfLink(promotedPod)
	f.data["10.0.0.12"] = redisservice.DataState{Keys: 500, Upstream: lostMaster, IDs: []string{"old"}}
	f.masters[goneSentinels[0]] = openFailover("reconf_slaves", "3")
	f.promoted = map[string]string{goneSentinels[0]: promotedPod}
	f.masters[goneSentinels[1]], f.masters[goneSentinels[2]] = vote(promotedPod, "3", "master"), vote(promotedPod, "3", "master")
	return f, look
}

func TestElectedMasterThatFollowsItself(t *testing.T) {
	name := podHostname("default", "example-replication-1")
	for _, tc := range []struct {
		name  string
		setup func(f *goneFixture)
		stays bool
	}{
		{name: "its address, the failover of the former address is open"},
		{name: "its name", setup: func(f *goneFixture) { f.data[promotedPod] = selfLink(name) }},
		{name: "one Sentinel names it by name", setup: func(f *goneFixture) { f.masters[goneSentinels[1]]["ip"] = name }},
		{name: "no failover is open any more", setup: func(f *goneFixture) {
			f.masters[goneSentinels[0]] = vote(promotedPod, "3", "master")
		}},
		{name: "one Sentinel is silent", setup: func(f *goneFixture) {
			f.readErr[goneSentinels[2]] = errors.New("i/o timeout")
		}},
		{name: "one Sentinel is silent, the failover is about to end", setup: func(f *goneFixture) {
			f.readErr[goneSentinels[2]] = errors.New("i/o timeout")
			f.masters[goneSentinels[0]] = openFailover("update_config", "3")
		}},
		{name: "one Sentinel is silent, the leader does not say whom it promoted", stays: true, setup: func(f *goneFixture) {
			f.readErr[goneSentinels[2]] = errors.New("i/o timeout")
			f.promoted = nil
		}},
		{name: "one Sentinel is silent, the leader promoted another pod", stays: true, setup: func(f *goneFixture) {
			f.readErr[goneSentinels[2]] = errors.New("i/o timeout")
			f.masters[goneSentinels[0]] = openFailover("reconf_slaves", "4")
			f.promoted[goneSentinels[0]] = "10.0.0.12"
		}},
		{name: "a failover away from it is open", stays: true, setup: func(f *goneFixture) {
			f.masters[goneSentinels[2]]["flags"] = "master,failover_in_progress"
		}},
		{name: "a failover away from it can start", stays: true, setup: func(f *goneFixture) {
			f.masters[goneSentinels[2]]["flags"] = "s_down,o_down,master"
		}},
		{name: "it holds no keys", stays: true, setup: func(f *goneFixture) {
			f.data[promotedPod] = redisservice.DataState{Upstream: promotedPod, IDs: []string{"new", "old"}}
		}},
		{name: "it still loads", stays: true, setup: func(f *goneFixture) {
			f.data[promotedPod] = redisservice.DataState{Keys: 500, Busy: true, Upstream: promotedPod, IDs: []string{"old"}}
		}},
		{name: "it follows another pod", stays: true, setup: func(f *goneFixture) { f.data[promotedPod] = selfLink("10.0.0.12") }},
		{name: "only one Sentinel names it", stays: true, setup: func(f *goneFixture) {
			f.masters[goneSentinels[0]] = openFailover("wait_promotion", "2")
			f.masters[goneSentinels[2]] = vote(lostMaster, "2", "master")
		}},
		{name: "a newer election names another pod", stays: true, setup: func(f *goneFixture) {
			f.masters[goneSentinels[0]] = vote("10.0.0.12", "4", "master")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, look := startSelfLink(t)
			if tc.setup != nil {
				tc.setup(f)
			}
			require.NoError(t, look())
			if tc.stays {
				require.Empty(t, f.stopped)
				return
			}
			require.Equal(t, []string{promotedPod}, f.stopped, "one look is enough")
			require.Empty(t, f.failovers)
		})
	}
}

// The Sentinel links the pod to itself again when its own failover ends.
func TestSecondSelfLink(t *testing.T) {
	f, look := startSelfLink(t)
	require.NoError(t, look())
	f.data[promotedPod] = redisservice.DataState{Master: true, Keys: 500, IDs: []string{"new", "old"}}
	require.NoError(t, look())
	require.Len(t, f.stopped, 1, "it is a master")
	f.data[promotedPod] = selfLink(promotedPod)
	require.NoError(t, look())
	require.Len(t, f.stopped, 2)
}

// The Sentinel can repeat its command before the next look: nobody read the pod as a master in between. The command
// before gave it a new replication id and dropped the oldest one, so its history is not known.
func TestSecondSelfLinkWithoutALookInBetween(t *testing.T) {
	f, look := startSelfLink(t)
	require.NoError(t, look())
	require.Len(t, f.stopped, 1)
	f.data[promotedPod] = redisservice.DataState{Keys: 500, Upstream: promotedPod, IDs: []string{"new2", "new"}}
	require.NoError(t, look())
	require.Len(t, f.stopped, 2)
}

// Another failover can start between the look and the command.
func TestSelfLinkIsReadAgainBeforeTheCommand(t *testing.T) {
	f, look := startSelfLink(t)
	reads := 0
	f.onMaster = func() {
		if reads++; reads > len(goneSentinels) {
			f.masters[goneSentinels[2]] = vote(promotedPod, "3", "s_down,o_down,master,failover_in_progress")
		}
	}
	require.NoError(t, look())
	require.Empty(t, f.stopped)
}

func TestSelfLinkCommandFails(t *testing.T) {
	f, look := startSelfLink(t)
	f.stopErr = errors.New("i/o timeout")
	require.Error(t, look())
	require.Error(t, look())
	require.Len(t, f.stopped, 2, "the next look tries again")
}
