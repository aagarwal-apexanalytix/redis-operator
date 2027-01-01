package startguard

import (
	"bytes"
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The answers of the DNS server of a test. The first three are codes of the protocol.
const (
	noAddress   = 0 // the name is there, but not with this kind of address
	serverFault = 2
	noName      = 3
	refusedCode = 5
	anAddress   = 100
	noAnswer    = 101
)

const (
	typeA    = 1
	typeAAAA = 28
)

// dnsServer answers each question by its type. The answer about IPv4 comes later than the one about IPv6.
func dnsServer(t *testing.T, answers map[byte]int) *net.Resolver {
	t.Helper()
	server, err := (&net.ListenConfig{}).ListenPacket(context.Background(), "udp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = server.Close() })
	go func() {
		buffer := make([]byte, 1500)
		for {
			n, client, err := server.ReadFrom(buffer)
			if err != nil {
				return
			}
			question := bytes.Clone(buffer[:n])
			kind := question[endOfName(question)+1]
			reply := replyTo(question, answers[kind])
			if reply == nil {
				continue
			}
			if kind == typeA {
				time.Sleep(20 * time.Millisecond)
			}
			_, _ = server.WriteTo(reply, client)
		}
	}()
	return &net.Resolver{PreferGo: true, StrictErrors: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "udp", server.LocalAddr().String())
	}}
}

// endOfName returns where the type of the question begins.
func endOfName(question []byte) int {
	at := 12
	for question[at] != 0 {
		at += int(question[at]) + 1
	}
	return at + 1
}

func replyTo(question []byte, answer int) []byte {
	if answer == noAnswer {
		return nil
	}
	reply := question[:endOfName(question)+4]
	reply[2], reply[3] = 0x81, 0x80 // an answer of a server that asks others
	reply[7], reply[9], reply[11] = 0, 0, 0
	if answer != anAddress {
		reply[3] |= byte(answer)
		return reply
	}
	reply[7] = 1
	return append(reply, 0xc0, 12, 0, typeA, 0, 1, 0, 0, 0, 5, 0, 4, 10, 0, 0, 12)
}

func TestNoSuchNameNeedsBothAnswers(t *testing.T) {
	for name, tt := range map[string]struct {
		four, six int
		gone      bool
	}{
		"no such name":                             {noName, noName, true},
		"no address of any kind":                   {noAddress, noAddress, true},
		"the answer about IPv4 is lost":            {noAnswer, noAddress, false},
		"a fault in the answer about IPv4":         {serverFault, noAddress, false},
		"no such name and then a fault":            {serverFault, noName, false},
		"the server refuses to tell about IPv4":    {refusedCode, noAddress, false},
		"the answer about IPv6 is lost":            {noAddress, noAnswer, false},
		"an address, and no answer about the IPv6": {anAddress, noAnswer, false},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), askLimit)
			defer cancel()
			resolver := dnsServer(t, map[byte]int{typeA: tt.four, typeAAAA: tt.six})
			addresses, err := eachFamily(resolver)(ctx, "r-2."+domain+".")
			assert.Equal(t, tt.gone, noSuchName(err), "%v", err)
			if tt.four == anAddress {
				assert.Equal(t, []string{"10.0.0.12"}, addresses)
			}
		})
	}
}

func TestNeverTheMasterWithHalfAnAnswer(t *testing.T) {
	for name, fault := range map[string]error{"no answer about IPv6": errDNSSilent, "a server with a fault": errDNSBroken} {
		t.Run(name, func(t *testing.T) {
			text, w := logged(t), alone0()
			w.half = fault
			w.then = map[time.Duration]func(){
				90 * time.Second: func() { assert.Contains(t, text.String(), "ALARM: "+unsure) },
				20 * time.Minute: func() { w.half = nil },
				29 * time.Minute: func() { assert.Empty(t, w.log) },
			}
			help(w, 31*time.Minute)
			assert.Equal(t, []string{"r-0"}, w.masters(), "10 minutes after the first whole answer")
			assert.NotContains(t, text.String(), "ALARM: "+listed([]string{"r-1"}))
		})
	}
}

func TestOnlyAConfirmedAnswerCounts(t *testing.T) {
	for name, tt := range map[string]struct {
		second      func(ctx context.Context, host string) ([]string, error)
		names, gone bool
		listed      []string
	}{
		"confirmed":         {func(context.Context, string) ([]string, error) { return nil, errNoSuchName }, true, true, nil},
		"no answer":         {func(context.Context, string) ([]string, error) { return nil, errDNSSilent }, false, false, nil},
		"it has an address": {func(context.Context, string) ([]string, error) { return []string{"10.0.0.9"}, nil }, true, false, []string{"r-1", "r-2"}},
		"nothing confirms":  {nil, false, false, nil},
	} {
		t.Run(name, func(t *testing.T) {
			set := setFor(fakeNet{})
			set.Resolve = func(context.Context, string) ([]string, error) { return nil, errNoSuchName }
			set.Confirm = tt.second
			view := set.Look(context.Background())
			assert.Equal(t, tt.names, view.Names)
			assert.Equal(t, tt.gone, view.Gone)
			assert.Equal(t, tt.listed, view.Listed)
		})
	}
}
