package startguard

import (
	"context"
	"errors"
	"net"
	"strconv"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	rediscli "github.com/redis/go-redis/v9"
)

// Server sends the few commands of the helper. The client of the operator has no need for them.
type Server interface {
	// SetPriority sets replica-priority on a Redis server.
	SetPriority(ctx context.Context, to redis.ConnectionInfo, priority int) error
	// Follow makes a Redis server a replica of host.
	Follow(ctx context.Context, to redis.ConnectionInfo, host, port string) error
	// SeenPriority returns the priority that a Sentinel knows for the replica that is accepts.
	SeenPriority(ctx context.Context, sentinel redis.ConnectionInfo, group string, is func(host string) bool) (int, error)
}

type server struct{}

func (server) SetPriority(ctx context.Context, to redis.ConnectionInfo, priority int) error {
	client := dial(to)
	defer client.Close()
	return client.ConfigSet(ctx, "replica-priority", strconv.Itoa(priority)).Err()
}

func (server) Follow(ctx context.Context, to redis.ConnectionInfo, host, port string) error {
	client := dial(to)
	defer client.Close()
	return client.SlaveOf(ctx, host, port).Err()
}

func (server) SeenPriority(ctx context.Context, sentinel redis.ConnectionInfo, group string, is func(string) bool) (int, error) {
	client := rediscli.NewSentinelClient(options(sentinel))
	defer client.Close()
	replicas, err := client.Replicas(ctx, group).Result()
	if err != nil {
		return 0, err
	}
	for _, replica := range replicas {
		if is(replica["ip"]) {
			return strconv.Atoi(replica["slave-priority"])
		}
	}
	return 0, errors.New("the Sentinel does not know the replica")
}

func dial(to redis.ConnectionInfo) *rediscli.Client { return rediscli.NewClient(options(to)) }

func options(to redis.ConnectionInfo) *rediscli.Options {
	return &rediscli.Options{
		Addr: net.JoinHostPort(to.Host, to.Port), Password: to.Password, TLSConfig: to.TLSConfig,
		DialTimeout: askLimit, ReadTimeout: 2 * time.Second, WriteTimeout: askLimit,
		MaxRetries: -1, Protocol: 2, DisableIdentity: true,
	}
}
