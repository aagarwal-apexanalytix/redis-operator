// Package startguard has the commands of the start guard (FORK).
package startguard

import (
	"context"
	"errors"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"syscall"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/agent/startguard"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/util"
	"github.com/spf13/cobra"
)

// CMD returns the parent of the three commands: install copies this binary to where the Redis container finds it,
// run is what that container starts, help-out runs beside Redis in a pod that started as a replica.
func CMD() *cobra.Command {
	guard := &cobra.Command{
		Use:   "start-guard",
		Short: "Start Redis without ever making an empty pod the master of a set that has data",
	}
	guard.AddCommand(
		&cobra.Command{Use: "install PATH", Args: cobra.ExactArgs(1), RunE: func(_ *cobra.Command, args []string) error { return install(args[0]) }},
		&cobra.Command{Use: "run CONFIG SERVER [ARG...]", Args: cobra.MinimumNArgs(2), RunE: func(cmd *cobra.Command, args []string) error {
			return run(cmd.Context(), startguard.Prepare, args[0], args[1:])
		}},
		&cobra.Command{Use: "help-out", Args: cobra.NoArgs, RunE: func(cmd *cobra.Command, _ []string) error { return helpOut(cmd.Context()) }},
	)
	return guard
}

func install(path string) error {
	self, err := os.Executable()
	if err != nil {
		return err
	}
	from, err := os.Open(self)
	if err != nil {
		return err
	}
	defer from.Close()
	to, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755) //nolint:gosec // it must be executable
	if err != nil {
		return err
	}
	if _, err := io.Copy(to, from); err != nil {
		to.Close()
		return err
	}
	return to.Close()
}

type prepareFunc func(ctx context.Context, conf, dataDir string) (startguard.Start, error)

// run replaces itself with Redis, so that Redis is the first process and gets the signals itself. Whatever goes
// wrong before that, Redis starts.
func run(ctx context.Context, prepare prepareFunc, conf string, server []string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	start, err := prepare(ctx, conf, util.CoalesceEnv1("DATA_DIR", "/data"))
	switch {
	case errors.Is(err, startguard.ErrNotEmpty):
		log.Printf("start guard: %v, Redis starts as without the guard", err)
	case err != nil:
		log.Printf("start guard: ALARM: %v, Redis starts as without the guard and can be an empty master", err)
	case start.Way == startguard.Follow || start.Way == startguard.Park:
		startHelper()
	}
	path, err := exec.LookPath(server[0])
	if err != nil {
		return err
	}
	return syscall.Exec(path, append(server, conf), os.Environ()) //nolint:gosec // the command comes from the operator
}

func startHelper() {
	self, err := os.Executable()
	if err != nil {
		log.Printf("start guard: no helper: %v", err)
		return
	}
	helper := exec.Command(self, "agent", "start-guard", "help-out") //nolint:gosec,noctx // it outlives this process
	helper.Stdout, helper.Stderr = os.Stdout, os.Stderr
	if err := helper.Start(); err != nil {
		log.Printf("start guard: no helper: %v", err)
	}
}

func helpOut(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, stop := signal.NotifyContext(ctx, syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	helper, err := startguard.HelperFromEnv(ctx)
	if err != nil {
		return err
	}
	helper.Run(ctx)
	return nil
}
