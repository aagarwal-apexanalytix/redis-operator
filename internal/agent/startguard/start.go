package startguard

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	agentutil "github.com/OT-CONTAINER-KIT/redis-operator/internal/agent/util"
)

const (
	// lookFor is how long the pod asks when it gets no clear answer, waitFor how long it stays down for a failover.
	lookFor = 10 * time.Second
	waitFor = 20 * time.Second
)

// ErrNotEmpty is no fault: the pod needs no guard.
var ErrNotEmpty = errors.New("the data directory holds a file, this pod is not empty")

// Prepare asks, writes the configuration file and returns how Redis starts. It has a result after waitFor at the
// latest. An error means that nothing was changed: Redis then starts as it did without the guard.
func Prepare(ctx context.Context, conf, dataDir string) (Start, error) {
	if HoldsFile(dataDir) {
		return Start{}, ErrNotEmpty
	}
	set, err := SetFromEnv()
	if err != nil {
		return Start{}, err
	}
	return prepare(ctx, set, conf, time.Now, pause)
}

func prepare(ctx context.Context, set *Set, conf string, now func() time.Time, sleep func(context.Context, time.Duration)) (Start, error) {
	start := choose(ctx, set, now, sleep)
	log.Printf("start guard: rule %s, pod %q", start.Rule, start.Pod)
	old, err := os.ReadFile(conf)
	if err != nil {
		return Start{}, fmt.Errorf("read the configuration: %w", err)
	}
	text, err := Configure(old, start, set.Host(start.Pod), set.Redis.Port)
	if err != nil {
		return Start{}, err
	}
	return start, agentutil.WriteFileAtomic(conf, string(text))
}

// choose asks until a rule gives a clear answer. A pod without one is parked after lookFor, one that waits for a
// failover after waitFor.
func choose(ctx context.Context, set *Set, now func() time.Time, sleep func(context.Context, time.Duration)) Start {
	begin := now()
	for {
		spent := now().Sub(begin)
		start := Decide(set.Look(ctx), spent < waitFor)
		if start.Way == Follow || start.Way == Lead || ctx.Err() != nil {
			return start
		}
		if start.Way == Park && spent >= lookFor {
			return start
		}
		sleep(ctx, time.Second)
	}
}
