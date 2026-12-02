//go:build failpoints

package failpoint

import (
	"os"
	"strconv"
	"strings"
	"sync/atomic"
)

// RAIL_FAILPOINT="name" crashes the first time the named point is hit;
// "name:N" crashes on the Nth hit, so the harness can let some work
// succeed before the crash.
var (
	target       = ""
	nth    int64 = 1
	hits   atomic.Int64
)

func init() {
	spec := os.Getenv("RAIL_FAILPOINT")
	name, count, ok := strings.Cut(spec, ":")
	target = name
	if ok {
		if n, err := strconv.ParseInt(count, 10, 64); err == nil && n > 0 {
			nth = n
		}
	}
}

// Inject exits the process with status 137 (what a SIGKILL'd process
// reports) when name is the configured failpoint and its hit count is
// reached. os.Exit runs no deferred code and flushes nothing, like a crash;
// the OS page cache survives, as it does after a real process crash.
func Inject(name string) {
	if target == "" || name != target {
		return
	}
	if hits.Add(1) >= nth {
		os.Stderr.WriteString("failpoint " + name + " triggered, exiting 137\n")
		os.Exit(137)
	}
}
