package startguard

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os"
	"testing"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/stretchr/testify/assert"
)

// ownRedis says what is wrong between a helper and the Redis beside it.
type ownRedis struct {
	hangs bool // it looks for its master without DNS: 5 s without an answer, then 1 s with
	dead  bool // it never answers
}

var errOwn = errors.New("the own Redis does not answer")

// fromPod is the world as the helper of one pod reaches it.
type fromPod struct {
	*world
	self  string
	clock *clock
	began time.Time
}

func (f fromPod) reach(to redis.ConnectionInfo) (redis.ConnectionInfo, error) {
	if to.Host != f.self+"."+domain {
		return to, nil
	}
	return to, f.wait(0)
}

// wait is a question to the own Redis, after one second for the look at the others. 3 s is the default of the client.
func (f fromPod) wait(most time.Duration) error {
	if pod := f.pods[f.self]; !f.own.dead && (!f.own.hangs || pod == nil || pod.Master || pod.Linked) {
		return nil
	}
	if most == 0 {
		most = 3 * time.Second
	}
	f.clock.sleep(context.Background(), time.Second)
	left := 5*time.Second - f.clock.since(f.began)%(6*time.Second)
	if f.own.dead || left > most {
		f.clock.sleep(context.Background(), most)
		return errOwn
	}
	f.clock.sleep(context.Background(), max(left, 0))
	return nil
}

func (f fromPod) Connect(info *redis.ConnectionInfo) redis.Service {
	to, err := f.reach(*info)
	if err != nil {
		return noService{}
	}
	return f.world.Connect(&to)
}

type noService struct{ redis.Service }

func (noService) DataState(context.Context) (redis.DataState, error) {
	return redis.DataState{}, errOwn
}

func (noService) StopReplication(context.Context) error { return errOwn }

func (f fromPod) SetPriority(ctx context.Context, to redis.ConnectionInfo, priority int) error {
	to, err := f.reach(to)
	if err != nil {
		return err
	}
	return f.world.SetPriority(ctx, to, priority)
}

func (f fromPod) Follow(ctx context.Context, to redis.ConnectionInfo, host, port string) error {
	to, err := f.reach(to)
	if err != nil {
		return err
	}
	return f.world.Follow(ctx, to, host, port)
}

func (f fromPod) Priority(ctx context.Context, from redis.ConnectionInfo) (int, error) {
	from, err := f.reach(from)
	if err != nil {
		return 0, err
	}
	return f.world.Priority(ctx, from)
}

func logged(t *testing.T) *bytes.Buffer {
	t.Helper()
	text := &bytes.Buffer{}
	log.SetOutput(text)
	t.Cleanup(func() { log.SetOutput(os.Stderr) })
	return text
}

const seesNobody = "ALARM: this pod sees no other pod and no Sentinel"

func TestOwnRedisHangsInStepWithTheHelper(t *testing.T) {
	text, w := logged(t), slowCopy(0)
	w.cutOff("r-0")
	w.own = ownRedis{hangs: true}
	w.then = map[time.Duration]func(){
		50 * time.Second:               func() { assert.NotContains(t, text.String(), "ALARM") },
		90 * time.Second:               func() { assert.Contains(t, text.String(), seesNobody) },
		9*time.Minute + 50*time.Second: func() { assert.Empty(t, w.log) },
	}
	help(w, 11*time.Minute)
	assert.Equal(t, []string{"r-0"}, w.masters(), "it does not stay parked for ever")
	assert.Empty(t, w.then)
}

func TestOwnRedisNeverAnswers(t *testing.T) {
	const alarm = "ALARM: the Redis of this pod does not answer"
	text, w := logged(t), slowCopy(0)
	w.cutOff("r-0")
	w.own = ownRedis{dead: true}
	w.then = map[time.Duration]func(){
		50 * time.Second: func() { assert.NotContains(t, text.String(), "ALARM") },
		90 * time.Second: func() { assert.Contains(t, text.String(), alarm) },
	}
	help(w, 9*time.Minute)
	assert.Equal(t, 1, bytes.Count(text.Bytes(), []byte(alarm)))
	help(w, 15*time.Minute)
	assert.Empty(t, w.log, "nothing is promoted")
}
