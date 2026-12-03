// Command bench is Rail's load generator. It runs closed-loop producers
// and consumers against Rail (and Redis Streams for comparison) and
// reports throughput and latency, and it measures startup recovery time
// and index memory.
//
//	bench -mode matrix  -target rail  -raild bin/raild
//	bench -mode matrix  -target redis -redis 127.0.0.1:56379
//	bench -mode recovery
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

func main() {
	mode := flag.String("mode", "matrix", "matrix or recovery")
	target := flag.String("target", "rail", "rail or redis")
	raild := flag.String("raild", "bin/raild", "raild binary")
	addr := flag.String("addr", "127.0.0.1:17171", "address for the raild the bench starts")
	redisAddr := flag.String("redis", "127.0.0.1:56379", "Redis address")
	redisMaxLen := flag.Int64("redis-maxlen", 0, "trim the Redis stream to about this many entries (0 = never trim)")
	durabilities := flag.String("durability", "", "comma list: Rail fsync policies (default always,batch,never) or Redis modes (default aof-always,off)")
	producers := flag.String("producers", "1,16,64", "comma list of producer counts")
	sizes := flag.String("payloads", "128,1024", "comma list of payload sizes in bytes")
	consumers := flag.Int("consumers", 4, "consumer goroutines")
	reps := flag.Int("reps", 5, "repetitions per cell (the median is reported)")
	warmup := flag.Duration("warmup", 5*time.Second, "warm-up before measuring")
	duration := flag.Duration("duration", 30*time.Second, "measurement window")
	out := flag.String("out", "", "append raw per-run results (JSON lines) to this file")
	pprof := flag.Bool("pprof", false, "start raild with -pprof on 127.0.0.1:9100 (for profiling runs)")
	flag.Parse()

	if *mode == "recovery" {
		if err := recovery(); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	d := *durabilities
	if d == "" {
		d = map[string]string{"rail": "always,batch,never", "redis": "aof-always,off"}[*target]
	}
	m := matrix{target: *target, raild: *raild, addr: *addr, redis: *redisAddr, redisMaxLen: *redisMaxLen, reps: *reps, out: *out, pprof: *pprof,
		cfg: loadConfig{Consumers: *consumers, Warmup: *warmup, Duration: *duration}}
	if err := m.run(strings.Split(d, ","), ints(*producers), ints(*sizes)); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type matrix struct {
	target, raild, addr, redis, out string
	reps                            int
	redisMaxLen                     int64
	pprof                           bool
	cfg                             loadConfig
}

type row struct {
	System, Durability string
	Producers, Payload int
	Rep                int
	result
}

func (m matrix) run(durabilities []string, producers, sizes []int) error {
	fmt.Printf("target=%s reps=%d warmup=%s duration=%s consumers=%d\n", m.target, m.reps, m.cfg.Warmup, m.cfg.Duration, m.cfg.Consumers)
	if m.target == "redis" {
		fmt.Printf("redis version %s at %s, stream maxlen %d (0 = untrimmed)\n", redisVersion(m.redis), m.redis, m.redisMaxLen)
	}
	fmt.Println("| system | durability | producers | payload | publish msg/s | consume msg/s | publish p50 | p95 | p99 | e2e p99 | errors |")
	fmt.Println("|---|---|---|---|---|---|---|---|---|---|---|")
	for _, dur := range durabilities {
		for _, p := range producers {
			for _, size := range sizes {
				var runs []row
				for rep := 1; rep <= m.reps; rep++ {
					r, err := m.once(dur, p, size)
					if err != nil {
						return err
					}
					rw := row{System: m.target, Durability: dur, Producers: p, Payload: size, Rep: rep, result: r}
					m.save(rw)
					runs = append(runs, rw)
				}
				printMedian(runs)
			}
		}
	}
	return nil
}

func (m matrix) once(durability string, producers, size int) (result, error) {
	cfg := m.cfg
	cfg.Producers, cfg.Payload = producers, size
	var c client
	var err error
	if m.target == "redis" {
		c, err = startRedis(m.redis, durability, m.redisMaxLen)
	} else {
		var extra []string
		if m.pprof {
			extra = []string{"-pprof", "-metrics-addr", "127.0.0.1:9100"}
		}
		c, err = startRail(m.raild, durability, m.addr, extra...)
	}
	if err != nil {
		return result{}, err
	}
	defer c.Close()
	return runLoad(c, cfg), nil
}

func (m matrix) save(r row) {
	if m.out == "" {
		return
	}
	f, err := os.OpenFile(m.out, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return
	}
	defer f.Close()
	json.NewEncoder(f).Encode(r)
}

// printMedian prints the median of each metric across repetitions, and
// the total error count.
func printMedian(runs []row) {
	med := func(get func(row) float64) float64 {
		v := make([]float64, len(runs))
		for i, r := range runs {
			v[i] = get(r)
		}
		sort.Float64s(v)
		return v[len(v)/2]
	}
	ms := func(get func(row) time.Duration) string {
		return fmt.Sprintf("%.2fms", med(func(r row) float64 { return float64(get(r)) })/1e6)
	}
	var errs int64
	for _, r := range runs {
		errs += r.Errors
	}
	r := runs[0]
	fmt.Printf("| %s | %s | %d | %d B | %.0f | %.0f | %s | %s | %s | %s | %d |\n",
		r.System, r.Durability, r.Producers, r.Payload,
		med(func(r row) float64 { return r.PublishPerSec }), med(func(r row) float64 { return r.ConsumePerSec }),
		ms(func(r row) time.Duration { return r.P50 }), ms(func(r row) time.Duration { return r.P95 }),
		ms(func(r row) time.Duration { return r.P99 }), ms(func(r row) time.Duration { return r.E2EP99 }), errs)
}

func ints(s string) []int {
	var out []int
	for _, f := range strings.Split(s, ",") {
		if n, err := strconv.Atoi(strings.TrimSpace(f)); err == nil {
			out = append(out, n)
		}
	}
	return out
}
