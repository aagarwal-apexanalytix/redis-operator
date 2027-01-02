package startguard

import (
	"context"
	"errors"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
)

// askLimit bounds one question to one pod, with the lookup of its name.
const askLimit = time.Second

// ownLimit bounds one question to the Redis beside the helper. Without DNS a replica hangs for 5 s at each try to find
// its master, and answers nobody in that time. One look and one pause must stay shorter than gapLimit.
const ownLimit = 7 * time.Second

// Set is what a pod knows about its own set and its Sentinels.
type Set struct {
	// Base is the name of the set, Number the place of this pod in it, Size the number of pods. Number is negative for
	// the operator, which is no pod of the set.
	Base         string
	Number, Size int
	// Domain is what follows the name of a pod in its full address.
	Domain string
	// Redis reaches a pod of the set and Sentinel one of the Sentinels, both without a host.
	Redis, Sentinel redis.ConnectionInfo
	// Service resolves to the Sentinels that are Ready, Group is the name they use for the set.
	Service, Group string

	Client  redis.Client
	Resolve func(ctx context.Context, host string) ([]string, error)
	// Confirm looks a name up again after "no such name". Without it that answer never counts.
	Confirm func(ctx context.Context, host string) ([]string, error)
}

func (s *Set) pod(number int) string { return s.Base + "-" + strconv.Itoa(number) }

// Host returns the full address of a pod of the set.
func (s *Set) Host(pod string) string { return pod + "." + s.Domain }

// vote is the answer of one Sentinel.
type vote struct {
	answered bool
	host     string
	others   int
	failover bool
	down     bool // it sees the pod down
}

// Look asks all Sentinels and all other pods at the same time.
func (s *Set) Look(whole context.Context) *View {
	view := &View{Number: s.Number}
	lookups, half := make([]error, s.Size), make([]bool, s.Size)
	if s.Number >= 0 {
		view.Self = s.pod(s.Number)
	}
	addresses := make([][]string, s.Size)
	peers := make([]Peer, s.Size)
	var votes []vote
	var wait sync.WaitGroup
	for number := range s.Size {
		wait.Add(1)
		go func() {
			defer wait.Done()
			ctx, cancel := context.WithTimeout(whole, askLimit)
			defer cancel()
			addresses[number], lookups[number] = s.find(ctx, s.fullName(s.pod(number)))
			if number == s.Number {
				return
			}
			if noSuchName(lookups[number]) {
				wait.Add(1)
				go func() {
					defer wait.Done()
					addresses[number], lookups[number] = s.confirm(whole, s.fullName(s.pod(number)))
					half[number] = lookups[number] != nil && !noSuchName(lookups[number])
				}()
			}
			peers[number] = s.askPod(ctx, number)
		}()
	}
	wait.Add(1)
	go func() {
		defer wait.Done()
		votes = s.askSentinels(whole)
	}()
	wait.Wait()
	s.names(view, addresses, lookups)
	view.Half = slices.Contains(half, true)
	view.Peers = peers
	if s.Number >= 0 {
		view.Peers = slices.Delete(peers, s.Number, s.Number+1)
	}
	view.count(votes, func(host string) string { return s.podWith(host, addresses) })
	return view
}

// names reads what DNS says about the other pods. The own name is in the hosts file, it says nothing about DNS.
func (s *Set) names(view *View, addresses [][]string, lookups []error) {
	view.Gone = true
	for number, err := range lookups {
		if number == s.Number {
			continue
		}
		view.Names = view.Names || err == nil || noSuchName(err)
		view.Gone = view.Gone && noSuchName(err)
		if len(addresses[number]) > 0 {
			view.Listed = append(view.Listed, s.pod(number))
		}
	}
}

func (s *Set) askPod(ctx context.Context, number int) Peer {
	name := s.pod(number)
	peer := Peer{Name: name, Number: number}
	state := s.askPodState(ctx, number)
	if state == nil {
		return peer // silent, or it refuses the login: unknown, never empty
	}
	peer.Answered, peer.Master, peer.Busy, peer.Keys = true, state.Master, state.Busy, state.Keys
	peer.Linked, peer.Upstream = state.Linked, state.Upstream
	peer.Replicas, peer.IDs, peer.Offset = len(state.Attached), state.IDs, state.Offset
	return peer
}

// fullName ends with a dot, so that the search domains are not tried: a slow one would hide the answer.
func (s *Set) fullName(pod string) string { return s.Host(pod) + "." }

// noSuchName is an answer of DNS, and the usual one for a pod that is gone. A time-out or a fault is none.
func noSuchName(err error) bool {
	var fault *net.DNSError
	return errors.As(err, &fault) && fault.IsNotFound
}

// confirm asks again for a name that a lookup did not find.
func (s *Set) confirm(ctx context.Context, host string) ([]string, error) {
	if s.Confirm == nil {
		return nil, errors.New("nothing confirms that there is no such name")
	}
	ctx, cancel := context.WithTimeout(ctx, askLimit)
	defer cancel()
	return s.Confirm(ctx, host)
}

// eachFamily looks up a name and says "no such name" only when DNS says so for both kinds of addresses. Go asks for both
// at the same time and can keep the first error: for a pod without an IPv6 address that hides a lost answer about IPv4.
func eachFamily(resolver *net.Resolver) func(ctx context.Context, host string) ([]string, error) {
	return func(ctx context.Context, host string) ([]string, error) {
		var last error
		for _, network := range []string{"ip4", "ip6"} {
			found, err := resolver.LookupIP(ctx, network, host)
			if err == nil {
				addresses := make([]string, 0, len(found))
				for _, ip := range found {
					addresses = append(addresses, ip.String())
				}
				return addresses, nil
			}
			if !noSuchName(err) {
				return nil, err
			}
			last = err
		}
		return nil, last
	}
}

// find looks up a name. Without DNS a lookup takes up to a minute when nothing ends it.
func (s *Set) find(ctx context.Context, host string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, askLimit)
	defer cancel()
	return s.Resolve(ctx, host)
}

// nameless returns an error when no pod of the set has an address.
func (s *Set) nameless(ctx context.Context) error {
	var last error
	for number := range s.Size {
		if _, last = s.find(ctx, s.fullName(s.pod(number))); last == nil {
			return nil
		}
	}
	return last
}

// at returns how to reach a pod of the set. The operator has no own pod.
func (s *Set) at(pod string) redis.ConnectionInfo {
	info := s.Redis
	info.Host = s.Host(pod)
	if s.Number >= 0 && pod == s.pod(s.Number) {
		info.ReadTimeout = ownLimit
	}
	return info
}

// askPodState returns nil when the pod does not answer.
func (s *Set) askPodState(ctx context.Context, number int) *redis.DataState {
	info := s.at(s.pod(number))
	ctx, cancel := context.WithTimeout(ctx, max(askLimit, info.ReadTimeout))
	defer cancel()
	state, err := s.Client.Connect(&info).DataState(ctx)
	if err != nil {
		return nil
	}
	return &state
}

// isPod reports whether an address that a Sentinel gives belongs to the pod.
func (s *Set) isPod(ctx context.Context, pod, host string) bool {
	host = redis.NormalizeHost(host)
	if host == redis.NormalizeHost(s.Host(pod)) {
		return true
	}
	addresses, _ := s.find(ctx, s.fullName(pod))
	return slices.ContainsFunc(addresses, func(ip string) bool { return redis.NormalizeHost(ip) == host })
}

func (s *Set) askSentinels(ctx context.Context) []vote {
	hosts, err := s.find(ctx, s.Service)
	if err != nil {
		return nil
	}
	votes := make([]vote, len(hosts))
	var wait sync.WaitGroup
	for i, host := range hosts {
		wait.Add(1)
		go func() {
			defer wait.Done()
			ctx, cancel := context.WithTimeout(ctx, askLimit)
			defer cancel()
			votes[i] = s.askSentinel(ctx, host)
		}()
	}
	wait.Wait()
	return votes
}

func (s *Set) askSentinel(ctx context.Context, host string) vote {
	info := s.Sentinel
	info.Host = host
	fields, err := s.Client.Connect(&info).SentinelMaster(ctx, s.Group)
	if err != nil {
		return vote{}
	}
	if fields == nil {
		return vote{answered: true} // it knows no master for this group
	}
	others, _ := strconv.Atoi(fields["num-other-sentinels"])
	return vote{
		answered: true, host: fields["ip"], others: others,
		failover: strings.Contains(fields["flags"], "failover_in_progress"),
		down:     strings.Contains(fields["flags"], "s_down") || strings.Contains(fields["flags"], "o_down"),
	}
}

// podWith returns the pod of the set that has the address, "" for a foreign or an old one.
func (s *Set) podWith(host string, addresses [][]string) string {
	host = redis.NormalizeHost(host)
	for number := range s.Size {
		name := s.pod(number)
		if host == redis.NormalizeHost(s.Host(name)) {
			return name
		}
		if net.ParseIP(host) != nil && slices.ContainsFunc(addresses[number], func(ip string) bool { return redis.NormalizeHost(ip) == host }) {
			return name
		}
	}
	return ""
}

// count finds the pod that more than half of all Sentinels name. All are those that the answers know of, so a
// Sentinel that is away still counts.
func (v *View) count(votes []vote, podWith func(string) string) {
	all := 0
	named, up := map[string]int{}, map[string]int{}
	for _, one := range votes {
		if !one.answered {
			continue
		}
		v.Sentinels++
		all = max(all, one.others+1)
		v.Failover = v.Failover || one.failover
		if pod := podWith(one.host); pod != "" {
			named[pod]++
			if !one.down {
				up[pod]++
			}
		}
	}
	all = max(all, len(votes))
	v.Majority = v.Sentinels > 0 && 2*v.Sentinels > all
	for pod, n := range named {
		if 2*n > all {
			v.Named, v.Up = pod, 2*up[pod] > all
		}
	}
}
