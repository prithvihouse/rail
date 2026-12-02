// Command crashtest is Rail's crash-test harness. Each trial starts raild
// (built with -tags failpoints), runs a workload, crashes the process
// (SIGKILL at a random moment, or a named failpoint calling os.Exit(137)),
// restarts it, and checks the guarantees:
//
//   - every acknowledged publish is present and intact
//   - a group resumes at its persisted checkpoint, nothing below it redelivered
//   - a dead-lettered message is never lost from both the source and the DLQ
//
// These are PROCESS-crash trials. A killed process leaves the OS page cache
// intact, so passing them does not prove durability across power loss.
package main

import (
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type tally struct {
	trials, selfCrashed, acked, unackedKept, dlqDuplicates, violations int
}

func main() {
	raild := flag.String("raild", "bin/raild-fp", "raild binary built with -tags failpoints")
	iters := flag.Int("iter", 50, "trials per fsync policy")
	start := flag.Int("start", 0, "index of the first trial (to reproduce one trial)")
	seed := flag.Uint64("seed", 1, "random seed")
	policies := flag.String("fsync", "always,batch", "comma-separated fsync policies")
	work := flag.String("workdir", "", "directory for trial data (default: a new temp dir)")
	keep := flag.Bool("keep", false, "keep data of passing trials")
	verbose := flag.Bool("v", false, "print one line per trial")
	flag.Parse()

	if *work == "" {
		d, err := os.MkdirTemp("", "rail-crashtest-")
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		*work = d
	}
	fmt.Printf("rail crashtest: seed=%d iter=%d fsync=%s workdir=%s\n", *seed, *iters, *policies, *work)
	fmt.Println("NOTE: process-crash (SIGKILL/exit 137) trials; they do not prove power-loss durability.")

	failed := false
	for _, policy := range strings.Split(*policies, ",") {
		totals := map[string]*tally{}
		began := time.Now()
		for i := *start; i < *start+*iters; i++ {
			t0 := time.Now()
			it := runTrial(*raild, *work, policy, *seed, i)
			if *verbose {
				fmt.Printf("  trial %d %s: %s acked=%d unacked_kept=%d self_crashed=%t violations=%d\n",
					i, it.scenario, time.Since(t0).Round(time.Millisecond), it.acked, it.unackedKept, it.selfCrashed, len(it.violations))
			}
			t := totals[it.scenario]
			if t == nil {
				t = &tally{}
				totals[it.scenario] = t
			}
			t.trials++
			t.acked += it.acked
			t.unackedKept += it.unackedKept
			t.dlqDuplicates += it.dlqDuplicate
			if it.selfCrashed {
				t.selfCrashed++
			}
			if len(it.violations) > 0 {
				failed = true
				t.violations++
				fmt.Printf("VIOLATION fsync=%s trial=%d scenario=%s data=%s\n", policy, i, it.scenario, it.dir)
				for _, v := range it.violations {
					fmt.Println("  -", v)
				}
				fmt.Printf("  reproduce: %s -seed %d -fsync %s -start %d -iter 1 (timing is not deterministic)\n",
					os.Args[0], *seed, policy, i)
			} else if !*keep {
				os.RemoveAll(it.dir)
			}
			if (i-*start+1)%50 == 0 {
				fmt.Printf("  fsync=%s: %d/%d trials done (%s)\n", policy, i-*start+1, *iters, time.Since(began).Round(time.Second))
			}
		}
		report(policy, totals, time.Since(began))
	}
	fmt.Printf("reproduce: %s -raild %s -seed %d -iter %d -fsync %s\n", os.Args[0], *raild, *seed, *iters, *policies)
	if failed {
		fmt.Println("RESULT: FAIL (violations above)")
		os.Exit(1)
	}
	fmt.Println("RESULT: PASS (no violations)")
}

// runTrial picks a scenario from the trial's own RNG stream, so a trial can
// be re-run alone with -start.
func runTrial(raild, work, policy string, seed uint64, i int) *iteration {
	rng := rand.New(rand.NewPCG(seed, uint64(i)))
	dir := filepath.Join(work, fmt.Sprintf("%s-%04d", policy, i))
	os.MkdirAll(dir, 0o755)
	it := &iteration{raild: raild, dir: filepath.Join(dir, "data"), policy: policy,
		log: filepath.Join(dir, "raild.log"), rng: rng}
	switch p := rng.IntN(100); {
	case p < 40:
		it.scenario = "publish+SIGKILL"
		it.runPublish("")
	case p < 55:
		it.scenario = "publish+after_append_before_sync"
		it.runPublish(fmt.Sprintf("after_append_before_sync:%d", 1+rng.IntN(300)))
	case p < 70:
		it.scenario = "publish+after_sync_before_response"
		it.runPublish(fmt.Sprintf("after_sync_before_response:%d", 1+rng.IntN(100)))
	case p < 85:
		it.scenario = "consume+before_checkpoint_rename"
		it.runCheckpoint()
	default:
		it.scenario = "dlq+after_dlq_before_done"
		it.runDLQ()
	}
	return it
}

func report(policy string, totals map[string]*tally, took time.Duration) {
	names := make([]string, 0, len(totals))
	for n := range totals {
		names = append(names, n)
	}
	sort.Strings(names)
	fmt.Printf("\nfsync=%s results (%s):\n", policy, took.Round(time.Second))
	fmt.Println("| scenario | trials | crashed by failpoint | acked publishes checked | unacked records that survived | duplicate DLQ records | trials with violations |")
	fmt.Println("|---|---|---|---|---|---|---|")
	var sum tally
	for _, n := range names {
		t := totals[n]
		fmt.Printf("| %s | %d | %d | %d | %d | %d | %d |\n", n, t.trials, t.selfCrashed, t.acked, t.unackedKept, t.dlqDuplicates, t.violations)
		sum.trials += t.trials
		sum.selfCrashed += t.selfCrashed
		sum.acked += t.acked
		sum.unackedKept += t.unackedKept
		sum.dlqDuplicates += t.dlqDuplicates
		sum.violations += t.violations
	}
	fmt.Printf("| **total** | %d | %d | %d | %d | %d | %d |\n\n", sum.trials, sum.selfCrashed, sum.acked, sum.unackedKept, sum.dlqDuplicates, sum.violations)
}
