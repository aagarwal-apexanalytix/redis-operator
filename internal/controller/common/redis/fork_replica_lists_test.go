package redis

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	redisservice "github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

type listClient struct {
	masters            map[string]map[string]string
	masterErr, listErr map[string]error
	onList             func()
}

type listSentinel struct {
	redisservice.Service
	c    *listClient
	host string
}

func (c *listClient) Connect(info *redisservice.ConnectionInfo) redisservice.Service {
	return &listSentinel{c: c, host: info.Host}
}

func (s *listSentinel) SentinelMaster(context.Context, string) (map[string]string, error) {
	return s.c.masters[s.host], s.c.masterErr[s.host]
}

func (s *listSentinel) SentinelReplicas(context.Context, string) ([]string, error) {
	if s.c.onList != nil {
		s.c.onList()
	}
	return []string{cacheIP1 + ":6379"}, s.c.listErr[s.host]
}

// One Sentinel that gives no answer must not keep a new pod out: a quorum that names the master is enough.
func TestReadTheReplicaListsOfAQuorum(t *testing.T) {
	const silent, refuses, other, newer = "silent", "refuses the list", "names another master", "silent, knows a newer master"
	for name, tc := range map[string]struct {
		say  [3]string
		wait bool
	}{
		"no error":                      {},
		"one refuses":                   {say: [3]string{refuses}},
		"the last refuses":              {say: [3]string{2: refuses}},
		"one silent":                    {say: [3]string{silent}},
		"one names another":             {say: [3]string{other}},
		"two refuse":                    {say: [3]string{refuses, refuses}, wait: true},
		"three refuse":                  {say: [3]string{refuses, refuses, refuses}, wait: true},
		"one silent, one refuses":       {say: [3]string{silent, refuses}, wait: true},
		"one other, one refuses":        {say: [3]string{other, refuses}, wait: true},
		"one silent knows a newer one":  {say: [3]string{newer}},
		"the same, and another refuses": {say: [3]string{newer, "", refuses}, wait: true},
	} {
		t.Run(name, func(t *testing.T) {
			c := &listClient{masters: map[string]map[string]string{}, masterErr: map[string]error{}, listErr: map[string]error{}}
			for i, host := range sentinelIPs {
				c.masters[host] = epochReport(cacheIP0, "5", "master")
				switch tc.say[i] {
				case silent:
					c.masterErr[host] = errors.New("i/o timeout")
				case newer:
					c.masters[host], c.masterErr[host] = epochReport(cacheIP2, "6", "master"), errors.New("i/o timeout")
				case other:
					c.masters[host] = epochReport(cacheIP2, "4", "master")
				case refuses:
					c.listErr[host] = errors.New("NOPERM")
				}
			}
			lines := 0
			ctx := log.IntoContext(t.Context(), funcr.New(func(_, args string) {
				if strings.Contains(args, "does not give its replicas") {
					lines++
				}
			}, funcr.Options{}))
			obs, err := c.observe(t, ctx)
			require.Equal(t, len(c.listErr) > 0, lines > 0, "also logged while it waits")
			if tc.wait {
				require.ErrorIs(t, err, ErrSentinelUnconverged, "tried again every 5 s")
				return
			}
			require.NoError(t, err)
			require.Equal(t, cacheIP0, obs.ElectedHost)
			require.Equal(t, map[string]bool{"redis-0": false, "redis-1": true, "redis-2": false}, obs.TrackedReplicas)
		})
	}
}

// The quorum is the one of all Sentinels, not of those that name the master.
func TestReadTheReplicaListsWithFiveSentinels(t *testing.T) {
	c := &listClient{masters: map[string]map[string]string{}, listErr: map[string]error{}}
	hosts := append(slices.Clone(sentinelIPs), "10.0.1.13", "10.0.1.14")
	for i, host := range hosts {
		c.masters[host] = epochReport(cacheIP0, "5", "master")
		if i > 2 {
			c.masters[host] = epochReport(cacheIP2, "4", "master")
		}
	}
	obs, err := c.observe(t, t.Context(), hosts...)
	require.NoError(t, err)
	require.Equal(t, cacheIP0, obs.ElectedHost)
	c.listErr[hosts[0]] = errors.New("NOPERM")
	_, err = c.observe(t, t.Context(), hosts...)
	require.ErrorIs(t, err, ErrSentinelUnconverged)
}

func TestReadTheReplicaListOfTheOnlyElector(t *testing.T) {
	t.Run("only one names a pod that exists", func(t *testing.T) {
		c := &listClient{masters: map[string]map[string]string{}, listErr: map[string]error{}}
		for _, host := range sentinelIPs {
			c.masters[host] = epochReport(goneIP, "5", "master")
		}
		c.masters[sentinelIPs[0]] = epochReport(cacheIP0, "5", "master")
		obs, err := c.observe(t, t.Context())
		require.NoError(t, err)
		require.Equal(t, cacheIP0, obs.ElectedHost)
		require.True(t, obs.TrackedReplicas["redis-1"])
		c.listErr[sentinelIPs[0]] = errors.New("NOPERM")
		_, err = c.observe(t, t.Context())
		require.ErrorIs(t, err, ErrSentinelUnconverged)
	})
	t.Run("the operator stops", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		c := &listClient{masters: map[string]map[string]string{}, listErr: map[string]error{}, onList: cancel}
		for _, host := range sentinelIPs {
			c.masters[host] = epochReport(cacheIP0, "5", "master")
			c.listErr[host] = errors.New("closed")
		}
		_, err := c.observe(t, ctx)
		require.ErrorIs(t, err, context.Canceled)
	})
}

func (c *listClient) observe(t *testing.T, ctx context.Context, hosts ...string) (SentinelObservation, error) { //nolint:revive // the test comes first
	t.Helper()
	if hosts == nil {
		hosts = sentinelIPs
	}
	rs, _, objects := newSentinelFixture(hosts...)
	voters, err := StandaloneSentinelVoters(t.Context(), k8sfake.NewSimpleClientset(objects...), rs)
	require.NoError(t, err)
	voters.ExpectedCandidates = 3
	return ObserveSentinels(ctx, c, voters, redisCandidates(cacheIP0, cacheIP1, cacheIP2), true)
}
