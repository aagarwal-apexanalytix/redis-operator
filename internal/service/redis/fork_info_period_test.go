package redis

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestSentinelInfoPeriodReadsRESP2AndRESP3(t *testing.T) {
	for name, reply := range map[string]string{
		"RESP2": "*4\r\n$11\r\nINFO-PERIOD\r\n$5\r\n10000\r\n$11\r\nPING-PERIOD\r\n$4\r\n1000\r\n",
		"RESP3": "%2\r\n$11\r\nINFO-PERIOD\r\n$5\r\n10000\r\n$11\r\nPING-PERIOD\r\n$4\r\n1000\r\n",
	} {
		t.Run(name, func(t *testing.T) {
			svc, srv := testSentinelService(t, reply)
			period, err := svc.SentinelInfoPeriod(t.Context())
			require.NoError(t, err)
			require.Equal(t, 10*time.Second, period)
			require.Equal(t, [][]string{{"SENTINEL", "DEBUG"}}, srv.recordedCommands())
		})
	}
}

func TestSentinelInfoPeriodRefusesAnUnknownReply(t *testing.T) {
	for _, reply := range []string{"%1\r\n+PING-PERIOD\r\n+1000\r\n", "%1\r\n+INFO-PERIOD\r\n+0\r\n", "%1\r\n+INFO-PERIOD\r\n+x\r\n"} {
		svc, _ := testSentinelService(t, reply)
		_, err := svc.SentinelInfoPeriod(t.Context())
		require.Error(t, err)
		require.True(t, IsRefused(err), "it answers, but does not know this")
	}
}

func TestSetSentinelInfoPeriod(t *testing.T) {
	svc, srv := testSentinelService(t, "+OK\r\n")
	require.NoError(t, svc.SetSentinelInfoPeriod(t.Context(), 1001*time.Millisecond))
	require.Equal(t, [][]string{{"SENTINEL", "DEBUG", "INFO-PERIOD", "1001"}}, srv.recordedCommands())

	svc, _ = testSentinelService(t, "-ERR Unknown sentinel subcommand 'DEBUG'\r\n")
	require.True(t, IsRefused(svc.SetSentinelInfoPeriod(t.Context(), time.Second)))
	require.False(t, IsRefused(errors.New("i/o timeout")))
}
