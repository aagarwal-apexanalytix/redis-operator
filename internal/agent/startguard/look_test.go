package startguard

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
)

// fakeNet answers for each host. A host without an entry is silent.
type fakeNet struct {
	pods      map[string]redis.DataState
	sentinels map[string]map[string]string
}

type fakeServer struct {
	redis.Service
	net  fakeNet
	host string
}

func (n fakeNet) Connect(info *redis.ConnectionInfo) redis.Service {
	return fakeServer{net: n, host: info.Host}
}

func (s fakeServer) DataState(context.Context) (redis.DataState, error) {
	if state, ok := s.net.pods[s.host]; ok {
		return state, nil
	}
	return redis.DataState{}, errors.New("no answer")
}

func (s fakeServer) SentinelMaster(context.Context, string) (map[string]string, error) {
	if fields, ok := s.net.sentinels[s.host]; ok {
		return fields, nil
	}
	return nil, errors.New("no answer")
}

const domain = "r-headless.ns.svc.cluster.local"

func says(host string) map[string]string {
	return map[string]string{"ip": host, "num-other-sentinels": "2", "flags": "master"}
}

// allName gives three Sentinels that name the pod, none for "".
func allName(pod string) map[string]map[string]string {
	if pod == "" {
		return nil
	}
	one := says(pod + "." + domain)
	return map[string]map[string]string{"s0": one, "s1": one, "s2": one}
}

func lookFrom0(network fakeNet, sentinels ...string) *View {
	return setFor(network, sentinels...).Look(context.Background())
}

func setFor(network fakeNet, sentinels ...string) *Set {
	addresses := map[string][]string{
		"r-0." + domain: {"10.0.0.10"}, "r-1." + domain: {"10.0.0.11"}, "r-2." + domain: {"10.0.0.12"}, "sentinels": sentinels,
	}
	set := &Set{
		Base: "r", Size: 3, Domain: domain, Service: "sentinels", Group: "g", Client: network, Redis: redis.ConnectionInfo{Port: "6379"},
		Resolve: func(_ context.Context, host string) ([]string, error) {
			return addresses[strings.TrimSuffix(host, ".")], nil
		},
	}
	set.Confirm = func(ctx context.Context, host string) ([]string, error) { return set.Resolve(ctx, host) }
	return set
}

func TestLookCountsAllSentinels(t *testing.T) {
	const byName, byIP, foreign = "r-1." + domain, "10.0.0.11", "10.9.9.9"
	for _, tt := range []struct {
		name     string
		answers  map[string]map[string]string
		ready    []string
		named    string
		majority bool
	}{
		{"two of three, one by name and one by address", map[string]map[string]string{"s0": says(byName), "s1": says(byIP)}, []string{"s0", "s1"}, "r-1", true},
		{"one of three is no majority", map[string]map[string]string{"s0": says(byName)}, []string{"s0"}, "", false},
		{"three that name a foreign address", map[string]map[string]string{"s0": says(foreign), "s1": says(foreign), "s2": says(foreign)}, []string{"s0", "s1", "s2"}, "", true},
		{"they do not agree", map[string]map[string]string{"s0": says(byName), "s1": says("r-2." + domain)}, []string{"s0", "s1"}, "", true},
		{"none", nil, nil, "", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			view := lookFrom0(fakeNet{sentinels: tt.answers}, tt.ready...)
			assert.Equal(t, tt.named, view.Named)
			assert.Equal(t, tt.majority, view.Majority)
		})
	}
}

func TestLookAtThePods(t *testing.T) {
	view := lookFrom0(fakeNet{pods: map[string]redis.DataState{
		"r-1." + domain: {Master: true, Keys: 5, Attached: []string{"10.0.0.12"}, IDs: []string{"a"}, Offset: 7},
	}})
	assert.Equal(t, []Peer{
		{Name: "r-1", Number: 1, Answered: true, Master: true, Keys: 5, Replicas: 1, IDs: []string{"a"}, Offset: 7},
		{Name: "r-2", Number: 2},
	}, view.Peers)
	assert.Equal(t, Start{Rule: "R2", Way: Follow, Pod: "r-1"}, Decide(view, true))
}

func TestLookSeesAFailover(t *testing.T) {
	fields := says("10.0.0.10")
	fields["flags"] = "master,o_down,failover_in_progress"
	assert.True(t, lookFrom0(fakeNet{sentinels: map[string]map[string]string{"s0": fields}}, "s0").Failover)
}
