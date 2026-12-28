package redis

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	rediscli "github.com/redis/go-redis/v9"
)

var errUnknownPeriod = errors.New("the Sentinel does not report a valid INFO period")

// IsRefused (FORK) reports whether the server answered with an error, for example because it does not know
// the command or the user may not run it.
func IsRefused(err error) bool {
	var answer rediscli.Error
	return errors.Is(err, errUnknownPeriod) || errors.As(err, &answer) && !errors.Is(err, rediscli.Nil)
}

func (c *service) SentinelInfoPeriod(ctx context.Context) (time.Duration, error) {
	client := c.createClient()
	if client == nil {
		return 0, errors.New("cannot read the INFO period without a connection")
	}
	defer client.Close()

	cmd := rediscli.NewMapStringStringCmd(ctx, "SENTINEL", "DEBUG")
	if err := client.Process(ctx, cmd); err != nil {
		return 0, err
	}
	for name, value := range cmd.Val() {
		if strings.EqualFold(name, "info-period") {
			millis, err := strconv.ParseInt(value, 10, 64)
			if err != nil || millis <= 0 {
				return 0, fmt.Errorf("%w: %q", errUnknownPeriod, value)
			}
			return time.Duration(millis) * time.Millisecond, nil
		}
	}
	return 0, errUnknownPeriod
}

func (c *service) SetSentinelInfoPeriod(ctx context.Context, period time.Duration) error {
	client := c.createClient()
	if client == nil {
		return errors.New("cannot set the INFO period without a connection")
	}
	defer client.Close()

	return client.Do(ctx, "SENTINEL", "DEBUG", "INFO-PERIOD", period.Milliseconds()).Err()
}
