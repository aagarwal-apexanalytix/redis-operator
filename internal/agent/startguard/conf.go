package startguard

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// parkedPriority makes Sentinel never pick the pod, normalPriority is the default of Redis. preferredPriority makes it
// pick the pod before all others: a pod with data has it from shortly before its promotion until the Sentinels name it.
const (
	parkedPriority    = 0
	preferredPriority = 1
	normalPriority    = 100
)

// owned are the directives that the start program writes new each time. Sentinel saves the running settings into the
// file, and the file outlives a restart of the container.
var owned = map[string]bool{"replicaof": true, "slaveof": true, "replica-priority": true, "slave-priority": true}

// Configure returns conf without old replication directives and with those that start needs. host is the address of
// start.Pod.
func Configure(conf []byte, start Start, host, port string) ([]byte, error) {
	var out bytes.Buffer
	lines := bufio.NewScanner(bytes.NewReader(conf))
	lines.Buffer(nil, 1<<20)
	for lines.Scan() {
		fields := strings.Fields(lines.Text())
		if len(fields) > 0 && owned[strings.ToLower(fields[0])] {
			continue
		}
		out.WriteString(lines.Text() + "\n")
	}
	if err := lines.Err(); err != nil {
		return nil, fmt.Errorf("read the configuration: %w", err)
	}
	// A replica without data gets the normal priority from its helper after the first full copy. Until then Sentinel
	// would accept it, also when it never had a link.
	priority := parkedPriority
	if start.Way == Lead {
		priority = normalPriority
	}
	fmt.Fprintf(&out, "replica-priority %d\n", priority)
	if start.Way == Follow || start.Way == Park {
		fmt.Fprintf(&out, "replicaof %s %s\n", host, port)
	}
	return out.Bytes(), nil
}

// HoldsFile reports whether the data directory has a file that Redis loads at its start. Then the pod is not empty
// and starts as it always did. A directory that cannot be read counts as one with a file.
func HoldsFile(dir string) bool {
	for _, pattern := range []string{"*.rdb", "*.aof", "appendonlydir/*"} {
		found, err := filepath.Glob(filepath.Join(dir, pattern))
		if err != nil || len(found) > 0 {
			return true
		}
	}
	_, err := os.ReadDir(dir)
	return err != nil && !os.IsNotExist(err)
}
