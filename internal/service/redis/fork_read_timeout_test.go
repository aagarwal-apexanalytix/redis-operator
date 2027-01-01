package redis

import (
	"bufio"
	"context"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// slowRedis gives its first answer on each connection late, as a server that hangs. It knows INFO only.
func slowRedis(t *testing.T, late time.Duration) ConnectionInfo {
	t.Helper()
	var network net.ListenConfig
	listener, err := network.Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go answerLate(conn, late)
		}
	}()
	host, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	return ConnectionInfo{Host: host, Port: port}
}

func answerLate(conn net.Conn, late time.Duration) {
	defer conn.Close()
	const info = "# Replication\r\nrole:master\r\n# Keyspace\r\n"
	in := bufio.NewReader(conn)
	for {
		head, err := in.ReadString('\n')
		if err != nil {
			return
		}
		words, _ := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(head, "*")))
		command := ""
		for i := range 2 * words { // each word has a line with its length before it
			line, err := in.ReadString('\n')
			if err != nil {
				return
			}
			if i == 1 {
				command = strings.ToUpper(strings.TrimSpace(line))
			}
		}
		time.Sleep(late)
		late = 0
		answer := "-ERR unknown command\r\n"
		if command == "INFO" {
			answer = "$" + strconv.Itoa(len(info)) + "\r\n" + info + "\r\n"
		}
		if _, err := conn.Write([]byte(answer)); err != nil {
			return
		}
	}
}

func TestReadTimeout(t *testing.T) {
	t.Run("waits for a server that hangs", func(t *testing.T) {
		to := slowRedis(t, 3500*time.Millisecond) // longer than the default
		to.ReadTimeout = 7 * time.Second
		state, err := NewClient().Connect(&to).DataState(context.Background())
		require.NoError(t, err)
		assert.True(t, state.Master)
	})
	t.Run("the context ends it", func(t *testing.T) {
		to := slowRedis(t, 3500*time.Millisecond)
		to.ReadTimeout = 7 * time.Second
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		begin := time.Now()
		_, err := NewClient().Connect(&to).DataState(ctx)
		require.Error(t, err)
		assert.Less(t, time.Since(begin), 2*time.Second)
	})
}
