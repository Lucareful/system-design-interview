package consistenthash

import (
	"fmt"
	"sort"
	"strconv"
	"sync"

	"github.com/VictoriaMetrics/fastcache"
	"github.com/cespare/xxhash/v2"
)

const DefaultVirtualNodes = 256 // 每个机器的默认虚拟节点个数
const DefaultCacheMaxBytes = 32 * 1024 * 1024

type Machine struct {
	ID      string // 稳定唯一 ID，例如 worker-3；K8s 推荐 StatefulSet ordinal
	Address string // 可选，例如 10.0.1.23:8080
	Weight  int    // 机器容量权重，普通机器填 1
}

type VirtualNode struct {
	index        int    // 第几个虚拟节点
	location     uint64 // 虚拟节点在环上的位置
	machineIndex int    // 指向 machines 里的真实机器下标
}
type HashRing struct {
	mu               sync.RWMutex
	machines         []Machine
	virtualNodes     []VirtualNode
	virtualNodeCount int
	cache            *fastcache.Cache
	// strategyIDs records observed strategy IDs because fastcache doesn't support
	// key iteration. Entries evicted from fastcache may stay here until Rebuild
	// prunes them.
	strategyIDs map[string]struct{}
}

func NewHashRing(machines []Machine, virtualNodes int) (*HashRing, error) {
	if virtualNodes <= 0 {
		virtualNodes = DefaultVirtualNodes
	}

	virtualNode, err := buildRing(machines, virtualNodes)
	if err != nil {
		return nil, err
	}

	return &HashRing{
		virtualNodes:     virtualNode,
		machines:         machines,
		virtualNodeCount: virtualNodes,
		cache:            fastcache.New(DefaultCacheMaxBytes),
		strategyIDs:      make(map[string]struct{}),
	}, nil
}

// FindMachine 找到返回某个策略 ID 当前归属的机器
func (hr *HashRing) FindMachine(strategyID string) (Machine, bool) {
	hr.mu.RLock()
	if machine, ok := hr.fetchCachedMachine(strategyID); ok {
		hr.mu.RUnlock()
		return machine, true
	}
	hr.mu.RUnlock()

	hr.mu.Lock()
	defer hr.mu.Unlock()
	if machine, ok := hr.fetchCachedMachine(strategyID); ok {
		return machine, true
	}

	machine, ok := findMachineInRing(strategyID, hr.machines, hr.virtualNodes)
	if !ok {
		return Machine{}, false
	}
	hr.cache.Set([]byte(strategyID), []byte(machine.ID))
	hr.strategyIDs[strategyID] = struct{}{}
	return machine, true
}

// FetchStrategyIDs 返回当前 fastcache 中归属于指定机器的策略 ID。
func (hr *HashRing) FetchStrategyIDs(machineID string) ([]string, bool) {

	hr.mu.RLock()
	defer hr.mu.RUnlock()

	if _, ok := hr.fetchMachineByID(machineID); !ok {
		return nil, false
	}

	strategyIDs := make([]string, 0)
	for strategyID := range hr.strategyIDs {
		cachedMachineID, ok := hr.cache.HasGet(nil, []byte(strategyID))
		if ok && string(cachedMachineID) == machineID {
			strategyIDs = append(strategyIDs, strategyID)
		}
	}
	sort.Strings(strategyIDs)

	return strategyIDs, true
}

// Rebuild 用于机器扩缩容后更新 hash ring。
func (hr *HashRing) Rebuild(machines []Machine) error {
	if hr == nil {
		return fmt.Errorf("strategy: nil ring")
	}

	// 注意：构建新 ring 在锁外完成，只有最后替换字段时才加写锁。
	// cache 刷新需要和 machines/virtualNodes 保持同一个快照，因此仍在写锁内完成。
	virtualNodes, err := buildRing(machines, hr.virtualNodeCount)
	if err != nil {
		return err
	}

	hr.mu.Lock()
	defer hr.mu.Unlock()
	hr.machines = machines
	hr.virtualNodes = virtualNodes
	if len(hr.strategyIDs) == 0 || len(hr.machines) == 0 || len(hr.virtualNodes) == 0 {
		hr.cache.Reset()
		hr.strategyIDs = make(map[string]struct{})
		return nil
	}

	nextCache := fastcache.New(DefaultCacheMaxBytes)
	nextStrategyIDs := make(map[string]struct{}, len(hr.strategyIDs))
	for strategyID := range hr.strategyIDs {
		if _, ok := hr.cache.HasGet(nil, []byte(strategyID)); !ok {
			continue
		}
		if machine, ok := findMachineInRing(strategyID, hr.machines, hr.virtualNodes); ok {
			nextCache.Set([]byte(strategyID), []byte(machine.ID))
			nextStrategyIDs[strategyID] = struct{}{}
		}
	}
	hr.cache.Reset()
	hr.cache = nextCache
	hr.strategyIDs = nextStrategyIDs

	return nil
}

func (hr *HashRing) fetchCachedMachine(strategyID string) (Machine, bool) {
	machineID, ok := hr.cache.HasGet(nil, []byte(strategyID))
	if !ok {
		return Machine{}, false
	}

	return hr.fetchMachineByID(string(machineID))
}

func (hr *HashRing) fetchMachineByID(machineID string) (Machine, bool) {
	for _, machine := range hr.machines {
		if machine.ID == machineID {
			return machine, true
		}
	}
	return Machine{}, false
}

func findMachineInRing(strategyID string, machines []Machine, virtualNodes []VirtualNode) (Machine, bool) {
	if len(virtualNodes) == 0 || len(machines) == 0 {
		return Machine{}, false
	}

	h := xxhash.Sum64String(strategyID)

	i := sort.Search(len(virtualNodes), func(i int) bool {
		return virtualNodes[i].location >= h
	})
	if i == len(virtualNodes) {
		i = 0
	}

	return machines[virtualNodes[i].machineIndex], true
}

func buildRing(machines []Machine, virtualNodes int) ([]VirtualNode, error) {
	seen := make(map[string]struct{}, len(machines))
	virtualNode := make([]VirtualNode, 0, len(machines)*virtualNodes)

	for i, m := range machines {
		if m.ID == "" {
			return nil, fmt.Errorf("strategy: machine %d has empty ID", i)
		}

		if _, ok := seen[m.ID]; ok {
			return nil, fmt.Errorf("strategy: duplicate machine ID %q", m.ID)
		}
		seen[m.ID] = struct{}{}

		if m.Weight <= 0 {
			return nil, fmt.Errorf("strategy: machine %q has non-positive weight %d", m.ID, m.Weight)
		}

		if m.Weight > int(^uint(0)>>1)/virtualNodes {
			return nil, fmt.Errorf("strategy: machine %q weight %d overflows point count", m.ID, m.Weight)
		}

		virtualCount := m.Weight * virtualNodes // 权重越高的机器，在 hash ring 上放更多虚拟节点，从而分到更多策略。

		for virtual := 0; virtual < virtualCount; virtual++ {
			virtualNode = append(virtualNode, VirtualNode{
				location:     xxhash.Sum64String(m.ID + "\x00" + strconv.Itoa(virtual)),
				machineIndex: i,
				index:        virtual,
			})
		}
	}

	sort.Slice(virtualNode, func(i, j int) bool {
		if virtualNode[i].location != virtualNode[j].location {
			return virtualNode[i].location < virtualNode[j].location
		}

		left := machines[virtualNode[i].machineIndex].ID
		right := machines[virtualNode[j].machineIndex].ID
		if left != right {
			return left < right
		}

		return virtualNode[i].index < virtualNode[j].index
	})

	return virtualNode, nil
}
