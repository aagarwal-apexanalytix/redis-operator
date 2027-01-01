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

// TestBeat asks a server that answers nobody for 5 s and then everybody for 1 s, in the way and the times of the helper.
func TestBeat(t *testing.T) {
	var network net.ListenConfig
	listener, err := network.Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	begin := time.Now()
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go answerInBeat(conn, begin)
		}
	}()
	host, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	to, answers := ConnectionInfo{Host: host, Port: port}, 0
	for range 8 {
		time.Sleep(time.Second) // the look at the others
		asked := time.Since(begin)
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		_, err := NewClient().Connect(&to).DataState(ctx)
		cancel()
		t.Logf("asked %.2f s into the beat, %.2f s later: %v", (asked % (6 * time.Second)).Seconds(), (time.Since(begin) - asked).Seconds(), err)
		if err == nil {
			answers++
		}
		time.Sleep(2 * time.Second)
	}
	assert.NotZero(t, answers, "no question of eight had an answer")
}

func answerInBeat(conn net.Conn, begin time.Time) {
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
		for i := range 2 * words {
			line, err := in.ReadString('\n')
			if err != nil {
				return
			}
			if i == 1 {
				command = strings.ToUpper(strings.TrimSpace(line))
			}
		}
		time.Sleep(5*time.Second - time.Since(begin)%(6*time.Second))
		answer := "-ERR unknown command\r\n"
		if command == "INFO" {
			answer = "$" + strconv.Itoa(len(info)) + "\r\n" + info + "\r\n"
		}
		if _, err := conn.Write([]byte(answer)); err != nil {
			return
		}
	}
}
