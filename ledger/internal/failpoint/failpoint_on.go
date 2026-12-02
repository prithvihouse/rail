//go:build failpoints

package failpoint

import (
	"os"
	"strconv"
	"strings"
	"sync/atomic"
)

// LEDGER_FAILPOINT="name" or "name:N" exits with status 137 on the Nth hit.
var (
	target       = ""
	nth    int64 = 1
	hits   atomic.Int64
)

func init() {
	name, count, ok := strings.Cut(os.Getenv("LEDGER_FAILPOINT"), ":")
	target = name
	if n, err := strconv.ParseInt(count, 10, 64); ok && err == nil && n > 0 {
		nth = n
	}
}

// Inject exits the process when the named point reaches its hit count.
func Inject(name string) {
	if target == "" || name != target {
		return
	}
	if hits.Add(1) >= nth {
		os.Stderr.WriteString("failpoint " + name + " triggered, exiting 137\n")
		os.Exit(137)
	}
}
