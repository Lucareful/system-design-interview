package consistenthash

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"testing"
)

func TestNewHashRingValidatesMachines(t *testing.T) {
	tests := []struct {
		name        string
		machines    []Machine
		virtualNode int
		wantErr     string
	}{
		{
			name:        "empty machine ID",
			machines:    []Machine{{ID: "", Weight: 1}},
			virtualNode: 1,
			wantErr:     "empty ID",
		},
		{
			name:        "duplicate machine ID",
			machines:    []Machine{{ID: "worker-1", Weight: 1}, {ID: "worker-1", Weight: 1}},
			virtualNode: 1,
			wantErr:     "duplicate machine ID",
		},
		{
			name:        "non-positive weight",
			machines:    []Machine{{ID: "worker-1", Weight: 0}},
			virtualNode: 1,
			wantErr:     "non-positive weight",
		},
		{
			name:        "virtual node count overflow",
			machines:    []Machine{{ID: "worker-1", Weight: math.MaxInt}},
			virtualNode: 2,
			wantErr:     "overflows point count",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := NewHashRing(tt.machines, tt.virtualNode)
			if err == nil {
				t.Fatalf("NewHashRing() error = nil, want containing %q", tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("NewHashRing() error = %q, want containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestNewHashRingBuildsWeightedSortedVirtualNodes(t *testing.T) {
	machines := []Machine{
		{ID: "worker-a", Weight: 1},
		{ID: "worker-b", Weight: 3},
	}

	ring, err := NewHashRing(machines, 4)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	if got, want := len(ring.virtualNodes), 16; got != want {
		t.Fatalf("len(virtualNodes) = %d, want %d", got, want)
	}

	counts := map[string]int{}
	for i, node := range ring.virtualNodes {
		if i > 0 && ring.virtualNodes[i-1].location > node.location {
			t.Fatalf("virtualNodes are not sorted at index %d", i)
		}
		counts[ring.machines[node.machineIndex].ID]++
	}

	if got, want := counts["worker-a"], 4; got != want {
		t.Fatalf("worker-a virtual node count = %d, want %d", got, want)
	}
	if got, want := counts["worker-b"], 12; got != want {
		t.Fatalf("worker-b virtual node count = %d, want %d", got, want)
	}
}

func TestFindMachine(t *testing.T) {
	machines := []Machine{
		{ID: "worker-a", Weight: 1},
		{ID: "worker-b", Weight: 1},
	}

	ring, err := NewHashRing(machines, 1)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	machine, ok := ring.FindMachine("strategy-0")
	if !ok {
		t.Fatal("FindMachine() ok = false, want true")
	}
	if machine.ID != "worker-a" {
		t.Fatalf("FindMachine(strategy-0) = %q, want worker-a", machine.ID)
	}

	machine, ok = ring.FindMachine("strategy-9")
	if !ok {
		t.Fatal("FindMachine() ok = false, want true")
	}
	if machine.ID != "worker-b" {
		t.Fatalf("FindMachine(strategy-9) = %q, want worker-b", machine.ID)
	}
}

func TestFindMachineWrapsAfterLastVirtualNode(t *testing.T) {
	ring, err := NewHashRing([]Machine{
		{ID: "worker-a", Weight: 1},
		{ID: "worker-b", Weight: 1},
	}, 1)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	machine, ok := ring.FindMachine("strategy-5")
	if !ok {
		t.Fatal("FindMachine() ok = false, want true")
	}
	if machine.ID != "worker-a" {
		t.Fatalf("FindMachine(strategy-5) = %q, want wraparound owner worker-a", machine.ID)
	}
}

func TestFindMachineCachesStrategyOwner(t *testing.T) {
	ring, err := NewHashRing([]Machine{
		{ID: "worker-a", Weight: 1},
		{ID: "worker-b", Weight: 1},
	}, 1)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	machine, ok := ring.FindMachine("strategy-0")
	if !ok {
		t.Fatal("FindMachine() ok = false, want true")
	}
	if machine.ID != "worker-a" {
		t.Fatalf("FindMachine(strategy-0) = %q, want worker-a", machine.ID)
	}

	if cached, ok := ring.cache.HasGet(nil, []byte("strategy-0")); !ok || string(cached) != machine.ID {
		t.Fatalf("cache[strategy-0] = (%q, %v), want (%q, true)", cached, ok, machine.ID)
	}

	// Force the ring search path to pick worker-b. A correct cache hit must still
	// return the previously cached worker-a for the same strategy ID.
	ring.virtualNodes = []VirtualNode{{location: 0, machineIndex: 1}}

	machine, ok = ring.FindMachine("strategy-0")
	if !ok {
		t.Fatal("FindMachine() cached ok = false, want true")
	}
	if machine.ID != "worker-a" {
		t.Fatalf("FindMachine(strategy-0) cached = %q, want worker-a", machine.ID)
	}
}

func TestFindMachineReturnsFalseForNilOrEmptyRing(t *testing.T) {
	var nilRing *HashRing
	if machine, ok := nilRing.FindMachine("strategy-1"); ok || machine != (Machine{}) {
		t.Fatalf("nil ring FindMachine() = (%+v, %v), want zero machine and false", machine, ok)
	}

	emptyRing, err := NewHashRing(nil, 1)
	if err != nil {
		t.Fatalf("NewHashRing(nil) error = %v", err)
	}
	if machine, ok := emptyRing.FindMachine("strategy-1"); ok || machine != (Machine{}) {
		t.Fatalf("empty ring FindMachine() = (%+v, %v), want zero machine and false", machine, ok)
	}
}

func TestMachines(t *testing.T) {
	var nilRing *HashRing
	if machines := nilRing.Machines(); machines != nil {
		t.Fatalf("nil ring Machines() = %+v, want nil", machines)
	}

	want := []Machine{
		{ID: "worker-a", Address: "10.0.0.1:8080", Weight: 1},
		{ID: "worker-b", Address: "10.0.0.2:8080", Weight: 2},
	}

	ring, err := NewHashRing(want, 1)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	got := ring.Machines()
	if len(got) != len(want) {
		t.Fatalf("len(Machines()) = %d, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("Machines()[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
}

func TestStrategyIDsReturnsCachedStrategiesForMachine(t *testing.T) {
	ring, err := NewHashRing([]Machine{{ID: "worker-a", Weight: 1}}, 1)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	ids, ok := ring.FetchStrategyIDs("worker-a")
	if !ok {
		t.Fatal("StrategyIDs(worker-a) ok = false, want true")
	}
	if len(ids) != 0 {
		t.Fatalf("StrategyIDs(worker-a) before cache = %+v, want empty", ids)
	}

	if _, ok := ring.FindMachine("strategy-b"); !ok {
		t.Fatal("FindMachine(strategy-b) ok = false, want true")
	}
	if _, ok := ring.FindMachine("strategy-a"); !ok {
		t.Fatal("FindMachine(strategy-a) ok = false, want true")
	}

	ids, ok = ring.FetchStrategyIDs("worker-a")
	if !ok {
		t.Fatal("StrategyIDs(worker-a) ok = false after cache, want true")
	}
	want := []string{"strategy-a", "strategy-b"}
	if fmt.Sprint(ids) != fmt.Sprint(want) {
		t.Fatalf("StrategyIDs(worker-a) = %+v, want %+v", ids, want)
	}
}

func TestStrategyIDsReturnsFalseForNilRingOrUnknownMachine(t *testing.T) {
	var nilRing *HashRing
	if ids, ok := nilRing.FetchStrategyIDs("worker-a"); ok || ids != nil {
		t.Fatalf("nil ring StrategyIDs() = (%+v, %v), want nil and false", ids, ok)
	}

	ring, err := NewHashRing([]Machine{{ID: "worker-a", Weight: 1}}, 1)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	if ids, ok := ring.FetchStrategyIDs("worker-missing"); ok || ids != nil {
		t.Fatalf("StrategyIDs(worker-missing) = (%+v, %v), want nil and false", ids, ok)
	}
}

func TestStrategyIDsUsesCacheAfterRebuild(t *testing.T) {
	ring, err := NewHashRing([]Machine{{ID: "worker-a", Weight: 1}}, 1)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	if _, ok := ring.FindMachine("strategy-a"); !ok {
		t.Fatal("FindMachine(strategy-a) ok = false, want true")
	}
	if _, ok := ring.FindMachine("strategy-b"); !ok {
		t.Fatal("FindMachine(strategy-b) ok = false, want true")
	}

	if err := ring.Rebuild([]Machine{{ID: "worker-b", Weight: 1}}); err != nil {
		t.Fatalf("Rebuild() error = %v", err)
	}

	if ids, ok := ring.FetchStrategyIDs("worker-a"); ok || ids != nil {
		t.Fatalf("StrategyIDs(worker-a) after Rebuild = (%+v, %v), want nil and false", ids, ok)
	}

	ids, ok := ring.FetchStrategyIDs("worker-b")
	if !ok {
		t.Fatal("StrategyIDs(worker-b) ok = false after Rebuild, want true")
	}
	want := []string{"strategy-a", "strategy-b"}
	if fmt.Sprint(ids) != fmt.Sprint(want) {
		t.Fatalf("StrategyIDs(worker-b) = %+v, want %+v", ids, want)
	}
}

func TestRebuildRefreshesCachedStrategyOwners(t *testing.T) {
	ring, err := NewHashRing([]Machine{{ID: "worker-a", Weight: 1}}, 1)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	machine, ok := ring.FindMachine("strategy-1")
	if !ok {
		t.Fatal("FindMachine() ok = false, want true")
	}
	if machine.ID != "worker-a" {
		t.Fatalf("FindMachine() = %q, want worker-a", machine.ID)
	}

	want := Machine{ID: "worker-b", Address: "10.0.0.2:8080", Weight: 2}
	if err := ring.Rebuild([]Machine{want}); err != nil {
		t.Fatalf("Rebuild() error = %v", err)
	}

	if cached, ok := ring.cache.HasGet(nil, []byte("strategy-1")); !ok || string(cached) != want.ID {
		t.Fatalf("cache[strategy-1] after Rebuild = (%q, %v), want (%q, true)", cached, ok, want.ID)
	}

	machine, ok = ring.FindMachine("strategy-1")
	if !ok {
		t.Fatal("FindMachine() ok = false after Rebuild, want true")
	}
	if machine != want {
		t.Fatalf("FindMachine() after Rebuild = %+v, want %+v", machine, want)
	}
}

func TestRebuildKeepsCachedMachineIDFresh(t *testing.T) {
	ring, err := NewHashRing([]Machine{{ID: "worker-a", Address: "10.0.0.1:8080", Weight: 1}}, 1)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	if machine, ok := ring.FindMachine("strategy-1"); !ok || machine.Address != "10.0.0.1:8080" || machine.Weight != 1 {
		t.Fatalf("FindMachine() before Rebuild = (%+v, %v), want worker-a old metadata", machine, ok)
	}

	want := Machine{ID: "worker-a", Address: "10.0.0.9:8080", Weight: 3}
	if err := ring.Rebuild([]Machine{want}); err != nil {
		t.Fatalf("Rebuild() error = %v", err)
	}

	machine, ok := ring.FindMachine("strategy-1")
	if !ok {
		t.Fatal("FindMachine() ok = false after Rebuild, want true")
	}
	if machine != want {
		t.Fatalf("FindMachine() after Rebuild = %+v, want %+v", machine, want)
	}
}

func TestRebuildRefreshesCacheWhenMachineIsAdded(t *testing.T) {
	ring, err := NewHashRing([]Machine{
		{ID: "worker-a", Weight: 1},
		{ID: "worker-b", Weight: 1},
	}, 8)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	const strategyID = "strategy-add-5"
	machine, ok := ring.FindMachine(strategyID)
	if !ok {
		t.Fatal("FindMachine() ok = false, want true")
	}
	if machine.ID != "worker-b" {
		t.Fatalf("FindMachine(%q) before add = %q, want worker-b", strategyID, machine.ID)
	}

	if err := ring.Rebuild([]Machine{
		{ID: "worker-a", Weight: 1},
		{ID: "worker-b", Weight: 1},
		{ID: "worker-c", Weight: 1},
	}); err != nil {
		t.Fatalf("Rebuild() error = %v", err)
	}

	if cached, ok := ring.cache.HasGet(nil, []byte(strategyID)); !ok || string(cached) != "worker-c" {
		t.Fatalf("cache[%q] after add = (%q, %v), want (worker-c, true)", strategyID, cached, ok)
	}
	machine, ok = ring.FindMachine(strategyID)
	if !ok {
		t.Fatal("FindMachine() ok = false after add, want true")
	}
	if machine.ID != "worker-c" {
		t.Fatalf("FindMachine(%q) after add = %q, want worker-c", strategyID, machine.ID)
	}
}

func TestRebuildRefreshesCacheWhenCachedOwnerIsRemoved(t *testing.T) {
	ring, err := NewHashRing([]Machine{
		{ID: "worker-a", Weight: 1},
		{ID: "worker-b", Weight: 1},
		{ID: "worker-c", Weight: 1},
	}, 8)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	const strategyID = "strategy-delete-2"
	machine, ok := ring.FindMachine(strategyID)
	if !ok {
		t.Fatal("FindMachine() ok = false, want true")
	}
	if machine.ID != "worker-b" {
		t.Fatalf("FindMachine(%q) before delete = %q, want worker-b", strategyID, machine.ID)
	}

	if err := ring.Rebuild([]Machine{
		{ID: "worker-a", Weight: 1},
		{ID: "worker-c", Weight: 1},
	}); err != nil {
		t.Fatalf("Rebuild() error = %v", err)
	}

	if cached, ok := ring.cache.HasGet(nil, []byte(strategyID)); !ok || string(cached) != "worker-a" {
		t.Fatalf("cache[%q] after delete = (%q, %v), want (worker-a, true)", strategyID, cached, ok)
	}
	machine, ok = ring.FindMachine(strategyID)
	if !ok {
		t.Fatal("FindMachine() ok = false after delete, want true")
	}
	if machine.ID != "worker-a" {
		t.Fatalf("FindMachine(%q) after delete = %q, want worker-a", strategyID, machine.ID)
	}
}

func TestRebuildKeepsCacheOnValidationError(t *testing.T) {
	ring, err := NewHashRing([]Machine{{ID: "worker-a", Weight: 1}}, 1)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	machine, ok := ring.FindMachine("strategy-1")
	if !ok {
		t.Fatal("FindMachine() ok = false, want true")
	}
	if machine.ID != "worker-a" {
		t.Fatalf("FindMachine() = %q, want worker-a", machine.ID)
	}

	err = ring.Rebuild([]Machine{{ID: "", Weight: 1}})
	if err == nil {
		t.Fatal("Rebuild() error = nil, want validation error")
	}

	if cached, ok := ring.cache.HasGet(nil, []byte("strategy-1")); !ok || string(cached) != "worker-a" {
		t.Fatalf("cache[strategy-1] after failed Rebuild = (%q, %v), want (worker-a, true)", cached, ok)
	}

	machine, ok = ring.FindMachine("strategy-1")
	if !ok {
		t.Fatal("FindMachine() ok = false after failed Rebuild, want true")
	}
	if machine.ID != "worker-a" {
		t.Fatalf("FindMachine() after failed Rebuild = %q, want worker-a", machine.ID)
	}
}

func TestRebuildClearsCacheWhenMachinesAreRemoved(t *testing.T) {
	ring, err := NewHashRing([]Machine{{ID: "worker-a", Weight: 1}}, 1)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	if _, ok := ring.FindMachine("strategy-1"); !ok {
		t.Fatal("FindMachine() ok = false, want true")
	}
	if _, ok := ring.cache.HasGet(nil, []byte("strategy-1")); !ok {
		t.Fatal("cache[strategy-1] before Rebuild ok = false, want true")
	}

	if err := ring.Rebuild(nil); err != nil {
		t.Fatalf("Rebuild(nil) error = %v", err)
	}

	if cached, ok := ring.cache.HasGet(nil, []byte("strategy-1")); ok {
		t.Fatalf("cache[strategy-1] after Rebuild(nil) = (%q, %v), want miss", cached, ok)
	}
	if got := len(ring.strategyIDs); got != 0 {
		t.Fatalf("len(strategyIDs) after Rebuild(nil) = %d, want 0", got)
	}
	if machine, ok := ring.FindMachine("strategy-1"); ok || machine != (Machine{}) {
		t.Fatalf("FindMachine() after Rebuild(nil) = (%+v, %v), want zero machine and false", machine, ok)
	}
}

func TestRebuildDoesNotReviveFastcacheMiss(t *testing.T) {
	ring, err := NewHashRing([]Machine{{ID: "worker-a", Weight: 1}}, 1)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	if _, ok := ring.FindMachine("strategy-1"); !ok {
		t.Fatal("FindMachine() ok = false, want true")
	}
	ring.cache.Del([]byte("strategy-1"))

	if err := ring.Rebuild([]Machine{{ID: "worker-b", Weight: 1}}); err != nil {
		t.Fatalf("Rebuild() error = %v", err)
	}

	if cached, ok := ring.cache.HasGet(nil, []byte("strategy-1")); ok {
		t.Fatalf("cache[strategy-1] after Rebuild = (%q, %v), want miss", cached, ok)
	}
	if ids, ok := ring.FetchStrategyIDs("worker-b"); !ok || len(ids) != 0 {
		t.Fatalf("StrategyIDs(worker-b) after Rebuild = (%+v, %v), want empty and true", ids, ok)
	}
	if _, ok := ring.strategyIDs["strategy-1"]; ok {
		t.Fatal("strategyIDs still contains evicted strategy-1 after Rebuild")
	}
}

func TestFindMachineConcurrentWithRebuild(t *testing.T) {
	ring, err := NewHashRing([]Machine{
		{ID: "worker-a", Weight: 1},
		{ID: "worker-b", Weight: 1},
	}, 8)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup

	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			<-start
			for i := 0; i < 500; i++ {
				strategyID := fmt.Sprintf("strategy-%d-%d", worker, i)
				if machine, ok := ring.FindMachine(strategyID); !ok || machine.ID == "" {
					t.Errorf("FindMachine(%q) = (%+v, %v), want assigned machine", strategyID, machine, ok)
					return
				}
				if _, ok := ring.FetchStrategyIDs("worker-a"); !ok {
					t.Errorf("StrategyIDs(worker-a) ok = false, want true")
					return
				}
			}
		}(worker)
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < 100; i++ {
			machines := []Machine{
				{ID: "worker-a", Weight: 1},
				{ID: "worker-b", Weight: 1},
			}
			if i%2 == 0 {
				machines = append(machines, Machine{ID: "worker-c", Weight: 1})
			}
			if err := ring.Rebuild(machines); err != nil {
				t.Errorf("Rebuild() error = %v", err)
				return
			}
		}
	}()

	close(start)
	wg.Wait()
}

func TestDistributesOneMillionStrategiesAcrossEightMachines(t *testing.T) {
	const (
		machineCount         = 8
		strategyCount        = 1_000_000
		maxRelativeDeviation = 0.10 // 工程容忍度：默认 256 虚拟节点下，环上间距会带来少量非均匀性。
	)

	machines := make([]Machine, machineCount)
	for i := range machines {
		machines[i] = Machine{
			ID:      fmt.Sprintf("worker-%d", i+1),
			Address: fmt.Sprintf("10.0.0.%d:8080", i+1),
			Weight:  1,
		}
	}

	ring, err := NewHashRing(machines, DefaultVirtualNodes)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	counts := make(map[string]int, machineCount)
	for i := 0; i < strategyCount; i++ {
		machine, ok := ring.FindMachine(fmt.Sprintf("strategy-%d", i))
		if !ok {
			t.Fatalf("FindMachine(strategy-%d) ok = false, want true", i)
		}
		counts[machine.ID]++
	}

	wantPerMachine := float64(strategyCount) / machineCount
	maxAllowedDeviation := wantPerMachine * maxRelativeDeviation

	total := 0
	for _, count := range counts {
		total += count
	}
	if total != strategyCount {
		t.Fatalf("assigned strategies = %d, want %d", total, strategyCount)
	}

	machineIDs := make([]string, 0, machineCount)
	for _, machine := range machines {
		machineIDs = append(machineIDs, machine.ID)
	}
	sort.Strings(machineIDs)

	for _, id := range machineIDs {
		count := counts[id]
		deviation := math.Abs(float64(count) - wantPerMachine)
		t.Logf("%s: %d (%.2f%%, deviation %.2f%%)", id, count, float64(count)*100/strategyCount, deviation*100/wantPerMachine)

		if count == 0 {
			t.Fatalf("%s got no strategies", id)
		}
		if deviation > maxAllowedDeviation {
			t.Fatalf("%s got %d strategies, want within %.0f%% of %.0f", id, count, maxRelativeDeviation*100, wantPerMachine)
		}
	}
}

func TestRebuildReplacesRingAndKeepsOldRingOnError(t *testing.T) {
	ring, err := NewHashRing([]Machine{{ID: "worker-a", Weight: 1}}, 1)
	if err != nil {
		t.Fatalf("NewHashRing() error = %v", err)
	}

	err = ring.Rebuild([]Machine{{ID: "", Weight: 1}})
	if err == nil {
		t.Fatal("Rebuild() error = nil, want validation error")
	}

	machine, ok := ring.FindMachine("strategy-1")
	if !ok {
		t.Fatal("FindMachine() ok = false after failed rebuild, want true")
	}
	if machine.ID != "worker-a" {
		t.Fatalf("FindMachine() after failed rebuild = %q, want old owner worker-a", machine.ID)
	}

	if err := ring.Rebuild([]Machine{{ID: "worker-b", Weight: 1}}); err != nil {
		t.Fatalf("Rebuild() error = %v", err)
	}

	machine, ok = ring.FindMachine("strategy-1")
	if !ok {
		t.Fatal("FindMachine() ok = false after rebuild, want true")
	}
	if machine.ID != "worker-b" {
		t.Fatalf("FindMachine() after rebuild = %q, want worker-b", machine.ID)
	}
}
