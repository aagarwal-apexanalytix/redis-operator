package redis

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"time"
)

// DataState (FORK) is what a server says about its data in INFO.
type DataState struct {
	Master bool
	Keys   int64
	// Busy is set while the keys do not count: the server loads them or takes a full copy.
	Busy bool
	// Upstream is the master of a replica, Linked whether the link to it is up.
	Upstream string
	Linked   bool
	// IDs are the replication ids. Offsets of servers without a common one cannot be compared.
	IDs    []string
	Offset int64
	// Silence is the time since the last news from the master. A replica without a link does not say, it has 0.
	Silence time.Duration
	// RunID is that of the process.
	RunID string
	// Unpicked is a replica with a priority that the start guard sets for a while: with 0 Sentinel never picks it, with
	// 1 always first.
	Unpicked bool
	// Online are the replicas that have a full copy and follow, Attached are all.
	Online, Attached []string
}

func (c *service) DataState(ctx context.Context) (DataState, error) {
	client := c.createClient()
	if client == nil {
		return DataState{}, errors.New("cannot read the data state without a connection")
	}
	defer client.Close()

	info, err := client.Info(ctx).Result()
	if err != nil {
		return DataState{}, err
	}
	return ParseDataState(info)
}

// ParseDataState fails when the payload has no role or no keyspace section: no keys must be a fact.
func ParseDataState(info string) (DataState, error) {
	before, keyspace, found := strings.Cut(info, "# Keyspace")
	if !found {
		return DataState{}, errors.New("INFO has no keyspace section")
	}
	keys, err := countKeyspaceKeys(keyspace)
	if err != nil {
		return DataState{}, err
	}
	fields := infoFields(before)
	if fields["role"] == "" {
		return DataState{}, errors.New("INFO has no role")
	}
	state := DataState{
		Master:   fields["role"] == "master",
		Keys:     keys,
		Busy:     fields["loading"] == "1" || fields["async_loading"] == "1" || fields["master_sync_in_progress"] == "1",
		Attached: AttachedReplicaHosts(before),
	}
	if !state.Master {
		state.Upstream, state.Linked = NormalizeHost(fields["master_host"]), fields["master_link_status"] == "up"
	}
	for _, id := range []string{fields["master_replid"], fields["master_replid2"]} {
		if strings.Trim(id, "0") != "" {
			state.IDs = append(state.IDs, id)
		}
	}
	state.Offset, _ = strconv.ParseInt(fields["master_repl_offset"], 10, 64)
	if seconds, err := strconv.Atoi(fields["master_last_io_seconds_ago"]); err == nil {
		state.Silence = time.Duration(max(seconds, 0)) * time.Second
	}
	state.RunID = fields["run_id"]
	state.Unpicked = !state.Master && slices.Contains([]string{"0", "1"}, fields["slave_priority"])
	state.Online = onlineReplicas(fields)
	return state, nil
}

func infoFields(info string) map[string]string {
	fields := map[string]string{}
	for _, line := range strings.Split(info, "\r\n") {
		if name, value, ok := strings.Cut(line, ":"); ok {
			fields[name] = value
		}
	}
	return fields
}

func onlineReplicas(fields map[string]string) (hosts []string) {
	for name, value := range fields {
		index, isReplica := strings.CutPrefix(name, "slave")
		if _, err := strconv.Atoi(index); !isReplica || err != nil {
			continue
		}
		if replica := parseCommaFields(value); replica["state"] == "online" {
			hosts = append(hosts, replica["ip"])
		}
	}
	return hosts
}

func (c *service) SentinelFailover(ctx context.Context, group string) error {
	client := c.createClient()
	if client == nil {
		return errors.New("cannot ask for a failover without a connection")
	}
	defer client.Close()

	return client.Do(ctx, "SENTINEL", "FAILOVER", group).Err()
}

func (c *service) SentinelMasterHost(ctx context.Context, group string) (string, error) {
	client := c.createClient()
	if client == nil {
		return "", errors.New("cannot ask for the master without a connection")
	}
	defer client.Close()

	address, err := client.Do(ctx, "SENTINEL", "GET-MASTER-ADDR-BY-NAME", group).StringSlice()
	if err != nil {
		return "", err
	}
	if len(address) != 2 {
		return "", errors.New("the Sentinel gave no address of the master")
	}
	return address[0], nil
}

func (c *service) StopReplication(ctx context.Context) error {
	client := c.createClient()
	if client == nil {
		return errors.New("cannot stop the replication without a connection")
	}
	defer client.Close()

	return client.SlaveOf(ctx, "NO", "ONE").Err()
}
