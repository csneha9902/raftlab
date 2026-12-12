package chaos

import (
	"flag"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
	"github.com/csneha9902/raftlab/pkg/kv"
)

var (
	runsFlag = flag.Int("runs", 100, "number of seeded runs per chaos scenario")
	seedFlag = flag.Int64("seed", 1000, "starting seed for chaos runs (set with -runs=1 to replay one seed)")
)

func runChaosMatrix(t *testing.T, scenario ScenarioKind) {
	t.Helper()
	total := *runsFlag
	if testing.Short() && total > 20 {
		total = 20
	}
	baseSeed := *seedFlag

	passed := 0
	for i := 0; i < total; i++ {
		seed := baseSeed + int64(i)
		res, info, _, err := RunScenario(scenario, seed)
		if err != nil {
			t.Fatalf("scenario=%s seed=%d failed after %d/%d passes: %v\nreproduce: go test -race -v ./pkg/chaos -run ^%s$ -seed=%d -runs=1",
				scenario, seed, passed, total, err, t.Name(), seed)
		}
		if res != porcupine.Ok {
			outPath := filepath.Join(t.TempDir(), fmt.Sprintf("%s_seed_%d.porcupine.html", scenario, seed))
			_ = porcupine.VisualizePath(KVModel(), info, outPath)
			t.Fatalf("LINEARIZABILITY FAILURE scenario=%s seed=%d result=%v (trace=%s)\nreproduce: go test -race -v ./pkg/chaos -run ^%s$ -seed=%d -runs=1",
				scenario, seed, res, outPath, t.Name(), seed)
		}
		passed++
	}
	t.Logf("scenario=%s passed=%d/%d base_seed=%d", scenario, passed, total, baseSeed)
}

func TestChaosLeaderCrash(t *testing.T) {
	t.Parallel()
	runChaosMatrix(t, ScenarioLeaderCrash)
}

func TestChaosFollowerCrashRestart(t *testing.T) {
	t.Parallel()
	runChaosMatrix(t, ScenarioFollowerCrashRestart)
}

func TestChaosMinorityPartition(t *testing.T) {
	t.Parallel()
	runChaosMatrix(t, ScenarioMinorityPartition)
}

func TestChaosPartitionAndHeal(t *testing.T) {
	t.Parallel()
	runChaosMatrix(t, ScenarioPartitionAndHeal)
}

func TestChaosRepeatedRandomCrashesConcurrentClients(t *testing.T) {
	t.Parallel()
	runChaosMatrix(t, ScenarioRepeatedRandomCrashes)
}

func TestChaosPacketLossReorderDuplicate(t *testing.T) {
	t.Parallel()
	runChaosMatrix(t, ScenarioPacketLossReorderDup)
}

func TestPorcupineAndCustomCheckerSanity(t *testing.T) {
	// 1. Valid concurrent history: Put(x, "1") overlaps Get(x) -> "1"
	valid := []porcupine.Operation{
		{ClientId: 0, Input: KVInput{Op: kv.OpPut, Key: "x", Value: "1"}, Call: 10, Output: KVOutput{}, Return: 30},
		{ClientId: 1, Input: KVInput{Op: kv.OpGet, Key: "x"}, Call: 20, Output: KVOutput{Value: "1", Found: true}, Return: 40},
	}
	if !porcupine.CheckOperations(KVModel(), valid) {
		t.Fatalf("Porcupine rejected valid concurrent history")
	}
	if !CheckLinearizableCustom(valid) {
		t.Fatalf("Custom checker rejected valid concurrent history")
	}

	// 2. Non-linearizable stale read: Put(x, "2") completes strictly before Get(x) returns "1".
	stale := []porcupine.Operation{
		{ClientId: 0, Input: KVInput{Op: kv.OpPut, Key: "x", Value: "1"}, Call: 10, Output: KVOutput{}, Return: 20},
		{ClientId: 0, Input: KVInput{Op: kv.OpPut, Key: "x", Value: "2"}, Call: 25, Output: KVOutput{}, Return: 35},
		{ClientId: 1, Input: KVInput{Op: kv.OpGet, Key: "x"}, Call: 40, Output: KVOutput{Value: "1", Found: true}, Return: 50},
	}
	if porcupine.CheckOperations(KVModel(), stale) {
		t.Fatalf("Porcupine accepted non-linearizable stale read!")
	}
	if CheckLinearizableCustom(stale) {
		t.Fatalf("Custom checker accepted non-linearizable stale read!")
	}

	// 3. Cross-check Porcupine vs custom checker on a live randomized run.
	res, _, hist, err := RunScenario(ScenarioLeaderCrash, 12345)
	if err != nil || res != porcupine.Ok {
		t.Fatalf("RunScenario(12345) failed: res=%v err=%v", res, err)
	}
	if !CheckLinearizableCustom(hist) {
		t.Fatalf("Custom checker disagreed with Porcupine Ok on seed 12345 (len=%d, elapsed check)", len(hist))
	}
	_ = time.Second
}
