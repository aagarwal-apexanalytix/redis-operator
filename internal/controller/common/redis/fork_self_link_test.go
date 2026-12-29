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

type selfLinkCase struct {
	name  string
	setup func(f *goneFixture)
	stays bool
}

func runSelfLinks(t *testing.T, cases []selfLinkCase) {
	t.Helper()
	for _, tc := range cases {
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

func TestElectedMasterThatFollowsItself(t *testing.T) {
	name := podHostname("default", "example-replication-1")
	runSelfLinks(t, []selfLinkCase{
		{name: "its address, the failover of the former address is open"},
		{name: "its name", setup: func(f *goneFixture) { f.data[promotedPod] = selfLink(name) }},
		{name: "one Sentinel names it by name", setup: func(f *goneFixture) { f.masters[goneSentinels[1]]["ip"] = name }},
		{name: "no failover is open any more", setup: func(f *goneFixture) {
			f.masters[goneSentinels[0]] = vote(promotedPod, "3", "master")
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
	})
}

func TestElectedMasterFollowsItselfAndASentinelIsSilent(t *testing.T) {
	runSelfLinks(t, []selfLinkCase{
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
	})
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

// hanging is a Sentinel on a lost node: no error comes at once, the client waits longer than the look does.
type hanging struct {
	redisservice.Client
	host string
	// second is set when only the question for the promoted pod hangs.
	second bool
	end    chan struct{}
}

type hangingSentinel struct {
	redisservice.Service
	hanging
}

func hang(t *testing.T, f *goneFixture, host string, second bool) {
	t.Helper()
	end := make(chan struct{})
	t.Cleanup(func() { close(end) })
	f.h.redis = hanging{Client: f, host: host, second: second, end: end}
}

func (c hanging) Connect(info *redisservice.ConnectionInfo) redisservice.Service {
	service := c.Client.Connect(info)
	if info.Host != c.host {
		return service
	}
	return hangingSentinel{Service: service, hanging: c}
}

func (s hangingSentinel) SentinelMaster(ctx context.Context, group string) (map[string]string, error) {
	if s.second {
		return s.Service.SentinelMaster(ctx, group)
	}
	<-s.end
	return nil, errors.New("i/o timeout")
}

func (s hangingSentinel) SentinelMasterHost(context.Context, string) (string, error) {
	<-s.end
	return "", errors.New("i/o timeout")
}

func TestSelfLinkWhileASentinelHangs(t *testing.T) {
	f, look := startSelfLink(t)
	hang(t, f, goneSentinels[2], false)
	require.NoError(t, look())
	require.Equal(t, []string{promotedPod}, f.stopped)
}

// The leader promotes another pod now. That it runs a failover must be known also when it does not say whom it promoted.
func TestSelfLinkWhileTheLeaderHangsAtTheSecondQuestion(t *testing.T) {
	f, look := startSelfLink(t)
	f.masters[goneSentinels[0]]["ip"] = promotedPod
	hang(t, f, goneSentinels[0], true)
	require.NoError(t, look())
	require.Empty(t, f.stopped)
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
