package startguard

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/agent/startguard"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// parkInTest makes run believe that the pod must be parked: the test host is no pod of a set.
const parkInTest = "START_GUARD_TEST_PARK"

// TestMain lets the test binary act as the operator binary, so that the commands run as real processes.
func TestMain(m *testing.M) {
	if len(os.Args) < 4 || os.Args[1] != "agent" || os.Args[2] != "start-guard" {
		os.Exit(m.Run())
	}
	if err := asOperator(os.Args[3:]); err != nil {
		fmt.Printf("%s failed: %v\n", os.Args[3], err)
		os.Exit(1)
	}
}

func asOperator(args []string) error {
	if args[0] == "run" && os.Getenv(parkInTest) != "" {
		park := func(context.Context, string, string) (startguard.Start, error) {
			return startguard.Start{Way: startguard.Park}, nil
		}
		return run(context.Background(), park, args[1], args[2:])
	}
	guard := CMD()
	guard.SetArgs(args)
	guard.SilenceUsage, guard.SilenceErrors = true, true
	return guard.Execute()
}

func installed(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "operator")
	guard := CMD()
	guard.SetArgs([]string{"install", path})
	require.NoError(t, guard.Execute())
	return path
}

func TestInstall(t *testing.T) {
	path := installed(t)
	info, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0o555), info.Mode().Perm()&0o555, "every user can run it")
	self, err := os.Executable()
	require.NoError(t, err)
	original, err := os.Stat(self)
	require.NoError(t, err)
	assert.Equal(t, original.Size(), info.Size())

	require.NoError(t, os.WriteFile(path, []byte("old"), 0o600))
	require.NoError(t, install(path))
	info, err = os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, original.Size(), info.Size(), "it replaces an old one")
	assert.Error(t, install(filepath.Join(path, "no", "directory")))
}

// startServer runs the installed binary as the container does. The server is a script that says what it got.
func startServer(t *testing.T, env ...string) (pid int, output, conf string) {
	t.Helper()
	dir := t.TempDir()
	conf = filepath.Join(dir, "redis.conf")
	require.NoError(t, os.WriteFile(conf, []byte("port 6379\n"), 0o600))
	server := filepath.Join(dir, "server")
	require.NoError(t, os.WriteFile(server, []byte("#!/bin/sh\necho \"server $$ $*\"\n"), 0o700))
	cmd := exec.CommandContext(t.Context(), installed(t), "agent", "start-guard", "run", conf, server)
	cmd.Env = append(os.Environ(), append(env, startguard.EnvSize+"=", "DATA_DIR="+dir+"/data")...)
	out, err := cmd.CombinedOutput() // it ends when the helper has ended too
	require.NoError(t, err, string(out))
	return cmd.Process.Pid, string(out), conf
}

func TestRunStartsTheServerWhateverHappens(t *testing.T) {
	pid, output, conf := startServer(t)
	assert.Contains(t, output, "ALARM: ")
	assert.Contains(t, output, "Redis starts as without the guard")
	assert.Contains(t, output, "server "+strconv.Itoa(pid)+" "+conf, "the same process, with its configuration")
	assert.NotContains(t, output, "help-out", "no helper")
	text, err := os.ReadFile(conf)
	require.NoError(t, err)
	assert.Equal(t, "port 6379\n", string(text), "nothing changed")
}

func TestRunStartsTheHelperOfAParkedPod(t *testing.T) {
	pid, output, conf := startServer(t, parkInTest+"=1")
	assert.Contains(t, output, "server "+strconv.Itoa(pid)+" "+conf)
	assert.Equal(t, 1, strings.Count(output, "help-out failed: "), "one helper ran, and ended because this host is no pod: %s", output)
}

func TestRunNeedsAServer(t *testing.T) {
	assert.Error(t, asOperator([]string{"run", "redis.conf"}))
	assert.Error(t, asOperator([]string{"run", "redis.conf", "/no/such/server"}))
}

func TestHelpOutNeedsASet(t *testing.T) {
	t.Setenv(startguard.EnvSize, "")
	assert.Error(t, asOperator([]string{"help-out"}))
}
