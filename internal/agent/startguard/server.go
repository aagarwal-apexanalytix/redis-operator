package startguard

import (
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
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
	// Priority reads replica-priority. INFO of a master does not have it.
	Priority(ctx context.Context, from redis.ConnectionInfo) (int, error)
	// Replicas returns the replicas that a Sentinel knows, with what it saw last.
	Replicas(ctx context.Context, sentinel redis.ConnectionInfo, group string) ([]Replica, error)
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

func (server) Priority(ctx context.Context, from redis.ConnectionInfo) (int, error) {
	client := dial(from)
	defer client.Close()
	values, err := client.ConfigGet(ctx, "replica-priority").Result()
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(values["replica-priority"])
}

func (server) Replicas(ctx context.Context, sentinel redis.ConnectionInfo, group string) ([]Replica, error) {
	client := rediscli.NewSentinelClient(options(sentinel))
	defer client.Close()
	answer, err := client.Replicas(ctx, group).Result()
	if err != nil {
		return nil, err
	}
	replicas := make([]Replica, 0, len(answer))
	for _, fields := range answer {
		replica, err := parseReplica(fields)
		if err != nil {
			return nil, err
		}
		replicas = append(replicas, replica)
	}
	return replicas, nil
}

func parseReplica(fields map[string]string) (Replica, error) {
	priority, err := strconv.Atoi(fields["slave-priority"])
	if err != nil {
		return Replica{}, errors.New("the Sentinel shows no priority")
	}
	offset, err := strconv.ParseInt(fields["slave-repl-offset"], 10, 64)
	if err != nil {
		return Replica{}, errors.New("the Sentinel shows no offset")
	}
	flags := fields["flags"]
	return Replica{
		Host: fields["ip"], Priority: priority, Offset: offset, Master: fields["role-reported"] == "master",
		Down: strings.Contains(flags, "s_down") || strings.Contains(flags, "o_down") || strings.Contains(flags, "disconnected"),
	}, nil
}
func dial(to redis.ConnectionInfo) *rediscli.Client { return rediscli.NewClient(options(to)) }

func options(to redis.ConnectionInfo) *rediscli.Options {
	return &rediscli.Options{
		Addr: net.JoinHostPort(to.Host, to.Port), Password: to.Password, TLSConfig: to.TLSConfig,
		DialTimeout: askLimit, ReadTimeout: 2 * time.Second, WriteTimeout: askLimit,
		MaxRetries: -1, Protocol: 2, DisableIdentity: true,
	}
}
