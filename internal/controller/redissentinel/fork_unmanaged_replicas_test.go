package redissentinel

import (
	"testing"
	"time"

	rrvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redisreplication/v1beta2"
	rsvb2 "github.com/OT-CONTAINER-KIT/redis-operator/api/redissentinel/v1beta2"
	redischecker "github.com/OT-CONTAINER-KIT/redis-operator/internal/controller/common/redis"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/monitoring"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// noValue stands for a metric that is not there.
const noValue = -1

type reportFixture struct {
	healer   *fakeHealer
	r        *RedisSentinelReconciler
	instance *rsvb2.RedisSentinel
	registry *prometheus.Registry
	events   *record.FakeRecorder
	start    time.Time
	clock    time.Time
}

func newReportFixture(t *testing.T) *reportFixture {
	t.Helper()
	f := &reportFixture{healer: &fakeHealer{}, registry: prometheus.NewRegistry(), events: record.NewFakeRecorder(10)}
	f.r, f.instance = failoverInProgressSentinelReconciler(t, &fakeChecker{}, f.healer)
	f.r.Recorder = f.events
	f.start = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	f.clock = f.start
	f.r.now = func() time.Time { return f.clock }
	f.registry.MustRegister(monitoring.RedisSentinelUnexpectedReplicas, monitoring.RedisSentinelUnmanagedReplicas)
	f.drop()
	return f
}

func (f *reportFixture) drop() { f.r.dropReplicaReport(client.ObjectKeyFromObject(f.instance)) }

// values returns the metrics for the unexpected and for the unmanaged replicas.
func (f *reportFixture) values(t *testing.T) [2]int {
	t.Helper()
	values := [2]int{noValue, noValue}
	families, err := f.registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		at := 0
		if family.GetName() == "redissentinel_unmanaged_replicas" {
			at = 1
		}
		values[at] = int(family.GetMetric()[0].GetGauge().GetValue())
	}
	return values
}

// at is a check at this many seconds after the start that found these replicas.
func (f *reportFixture) at(t *testing.T, seconds int, replicas ...redischecker.UnmanagedReplica) [2]int {
	t.Helper()
	f.clock = f.start.Add(time.Duration(seconds) * time.Second)
	return f.check(t, replicas...)
}

// pass is a check that found these replicas, 30 s after the one before.
func (f *reportFixture) pass(t *testing.T, replicas ...redischecker.UnmanagedReplica) [2]int {
	t.Helper()
	f.clock = f.clock.Add(30 * time.Second)
	return f.check(t, replicas...)
}

func (f *reportFixture) check(t *testing.T, replicas ...redischecker.UnmanagedReplica) [2]int {
	t.Helper()
	f.healer.connected, f.healer.unmanaged = []string{}, append([]redischecker.UnmanagedReplica{}, replicas...)
	return f.reconcile(t)
}

func (f *reportFixture) reconcile(t *testing.T) [2]int {
	t.Helper()
	_, err := f.r.configureSentinels(t.Context(), f.instance, &rrvb2.RedisReplication{}, podWithIP("example-replication-0", "10.0.0.10"))
	require.NoError(t, err)
	return f.values(t)
}

var (
	reader   = redischecker.UnmanagedReplica{Host: "10.0.0.98"}
	stranger = redischecker.UnmanagedReplica{Host: "10.0.0.99", MayLead: true}
)

func TestReportReaderOnceTwoChecksSawIt(t *testing.T) {
	f := newReportFixture(t)
	require.Equal(t, [2]int{0, 0}, f.pass(t, reader))
	require.Empty(t, f.events.Events)
	require.Equal(t, [2]int{0, 1}, f.pass(t, reader))
	event := <-f.events.Events
	require.Contains(t, event, "Normal UnmanagedReplica")
	require.Contains(t, event, reader.Host)
	require.NotContains(t, event, "can be a cache of another set")

	require.Equal(t, [2]int{0, 1}, f.pass(t, reader))
	require.Empty(t, f.events.Events, "no second event for the same list")
	require.Equal(t, [2]int{0, 0}, f.pass(t))
	require.Empty(t, f.events.Events)

	// It starts again after a check without it.
	require.Equal(t, [2]int{0, 0}, f.pass(t, reader))
	require.Equal(t, [2]int{0, 1}, f.pass(t, reader))
	require.Len(t, f.events.Events, 1)
}

// The address of a pod that is gone looks alive until its Sentinel marks it down.
func TestReportNotAfterTwoChecksInAShortTime(t *testing.T) {
	f := newReportFixture(t)
	require.Equal(t, [2]int{0, 0}, f.at(t, 0, reader, stranger))
	require.Equal(t, [2]int{0, 0}, f.at(t, 5, reader, stranger))
	require.Empty(t, f.events.Events)
}

func TestReportWhileTheChecksAreCloseTogether(t *testing.T) {
	f := newReportFixture(t)
	for seconds := 0; seconds <= 20; seconds += 5 {
		require.Equal(t, [2]int{0, 0}, f.at(t, seconds, reader, stranger), "%d s", seconds)
	}
	require.Equal(t, [2]int{1, 1}, f.at(t, 25, reader, stranger))
	require.Len(t, f.events.Events, 2)
}

func TestReportStartsAgainAfterACheckWithoutIt(t *testing.T) {
	f := newReportFixture(t)
	require.Equal(t, [2]int{0, 0}, f.at(t, 0, reader, stranger))
	require.Equal(t, [2]int{0, 0}, f.at(t, 10))
	require.Equal(t, [2]int{0, 0}, f.at(t, 30, reader, stranger))
	require.Empty(t, f.events.Events)
}

func TestReportReplicaThatCanLeadAsUnexpected(t *testing.T) {
	f := newReportFixture(t)
	require.Equal(t, [2]int{0, 0}, f.pass(t, stranger))
	require.Empty(t, f.events.Events)
	require.Equal(t, [2]int{1, 0}, f.pass(t, stranger))
	event := <-f.events.Events
	require.Contains(t, event, "Warning UnexpectedReplica")
	require.Contains(t, event, stranger.Host)
	require.Empty(t, f.events.Events)

	// A host is in one metric only.
	require.Equal(t, [2]int{1, 0}, f.pass(t, stranger, reader))
	require.Equal(t, [2]int{1, 1}, f.pass(t, stranger, reader))
	require.Equal(t, [2]int{0, 1}, f.pass(t, redischecker.UnmanagedReplica{Host: stranger.Host}))
}

func TestReportKeepsTheValuesWithoutACheck(t *testing.T) {
	f := newReportFixture(t)
	f.pass(t, reader)
	f.healer.connected, f.healer.unmanaged = nil, nil
	require.Equal(t, [2]int{0, 0}, f.reconcile(t), "no check does not count as one that saw it")
	require.Equal(t, [2]int{0, 1}, f.pass(t, reader), "and does not start it again")
	f.pass(t, reader, stranger)
	require.Equal(t, [2]int{1, 1}, f.pass(t, reader, stranger))
	f.healer.connected, f.healer.unmanaged = nil, nil
	require.Equal(t, [2]int{1, 1}, f.reconcile(t))
}

func TestReportUnexpectedReplicaOnceForEachList(t *testing.T) {
	f := newReportFixture(t)
	for _, step := range []struct {
		hosts  []string
		events int
	}{
		{[]string{"10.0.0.96", "10.0.0.97"}, 1},
		{[]string{"10.0.0.96", "10.0.0.97"}, 0},
		{[]string{"10.0.0.97", "10.0.0.96"}, 0},
		{nil, 0},
		{[]string{"10.0.0.96"}, 1},
		{[]string{}, 0},
		{[]string{"10.0.0.96"}, 1},
	} {
		f.healer.connected, f.healer.unmanaged = step.hosts, nil
		values := f.reconcile(t)
		require.Len(t, f.events.Events, step.events, "%v", step.hosts)
		if step.hosts != nil {
			require.Equal(t, len(step.hosts), values[0])
		}
		for range step.events {
			require.Contains(t, <-f.events.Events, "Warning UnexpectedReplica")
		}
	}
}

// The caches of other sets are not always checked when the rest is.
func TestReportReplicaThatCanLeadBesideAPartialCheck(t *testing.T) {
	f := newReportFixture(t)
	f.pass(t, stranger)
	f.healer.connected = nil
	f.clock = f.clock.Add(30 * time.Second)
	require.Equal(t, [2]int{1, 0}, f.reconcile(t))
	f.healer.unmanaged = []redischecker.UnmanagedReplica{}
	require.Equal(t, [2]int{1, 0}, f.reconcile(t), "the value stays")
	f.healer.connected, f.healer.unmanaged = []string{"10.0.0.97"}, []redischecker.UnmanagedReplica{stranger}
	f.reconcile(t)
	f.clock = f.clock.Add(30 * time.Second)
	require.Equal(t, [2]int{2, 0}, f.reconcile(t))
}

func TestReportSaysWhenItCannotTell(t *testing.T) {
	f := newReportFixture(t)
	unsure := redischecker.UnmanagedReplica{Host: reader.Host, Unsure: true}
	f.pass(t, unsure)
	f.pass(t, unsure)
	require.Contains(t, <-f.events.Events, "can be a cache of another set")
}

func TestReportIsDroppedWithTheSet(t *testing.T) {
	f := newReportFixture(t)
	f.pass(t, reader, stranger)
	require.Equal(t, [2]int{1, 1}, f.pass(t, reader, stranger))
	f.drop()
	require.Equal(t, [2]int{noValue, noValue}, f.values(t))
	require.Equal(t, [2]int{0, 0}, f.pass(t, reader, stranger), "a new set with this name starts from nothing")
}
