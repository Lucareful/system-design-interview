# Consistent Hash Strategy Router

这个模块实现了一个面向“策略 ID -> 机器”的一致性哈希路由器。核心目标是：

- 同一个 `strategyID` 在机器列表不变时稳定落到同一台机器；
- 机器新增或删除时，只让一部分策略迁移；
- 已查询过的策略使用 cache，避免每次都在 hash ring 上 `sort.Search`；
- 支持反查某台机器上当前 cache 中的策略 ID。

## 核心数据模型

```go
type Machine struct {
    ID      string
    Address string
    Weight  int
}

type HashRing struct {
    mu               sync.RWMutex
    machines         []Machine
    virtualNodes     []VirtualNode
    virtualNodeCount int
    cache            *fastcache.Cache
    strategyIDs      map[string]struct{}
}
```

### `machines`

`machines` 是真实机器列表。`Machine.ID` 是稳定唯一标识，cache 中只保存这个 ID。

调用方需要保证传入 `NewHashRing` / `Rebuild` 的 `machines` slice 后续不要被外部随意修改；模块不做防御性拷贝，避免额外冗余设计。

### `virtualNodes`

`virtualNodes` 是一致性哈希环上的虚拟节点。每台机器根据 `Weight * virtualNodeCount` 生成多个虚拟节点。

虚拟节点按 `location` 排序。查询时对 `strategyID` 计算 hash，然后通过二分搜索找到第一个 `location >= hash` 的虚拟节点；如果超过尾部，则回绕到第一个虚拟节点。

### `cache`

`cache` 使用 [`github.com/VictoriaMetrics/fastcache`](https://github.com/VictoriaMetrics/fastcache)。

存储格式是：

```text
strategyID -> machineID
```

这里不直接缓存完整 `Machine`，原因是 `Rebuild` 后同一个 `machineID` 的 `Address` / `Weight` 可能变化。cache 命中时会用 `machineID` 再到当前 `machines` 中取完整 `Machine`，从而返回最新机器信息。

### `strategyIDs`

`fastcache` 不支持遍历所有 key，所以额外保留：

```go
strategyIDs map[string]struct{}
```

它记录“曾经进入 cache 的 strategyID”，用于：

- `StrategyIDs(machineID)` 扫描当前 cache；
- `Rebuild` 时刷新已缓存策略的归属。

注意：`fastcache` 可能因为容量或 hash collision 驱逐条目。`strategyIDs` 中的 key 不一定还存在于 `fastcache`。因此读取时必须先用 `cache.HasGet` 确认 key 当前仍存在。

## 查询流程：`FindMachine`

`FindMachine(strategyID)` 的流程：

1. 先加读锁查 cache；
2. cache 命中：从 cache 得到 `machineID`，再从当前 `machines` 中取完整 `Machine`；
3. cache miss：释放读锁，改拿写锁；
4. 写锁下再查一次 cache，避免并发 miss 时重复计算；
5. 仍然 miss 时，按一致性哈希环计算归属机器；
6. 将 `strategyID -> machineID` 写入 `fastcache`，并把 `strategyID` 加入 `strategyIDs` registry。

之所以写锁下要再次查 cache，是为了处理这种并发窗口：多个 goroutine 同时 miss，同一个 goroutine 写入 cache 后，后续等待写锁的 goroutine 可以直接复用结果，而不是重复 `sort.Search`。

## 反查流程：`StrategyIDs`

`StrategyIDs(machineID)` 返回当前 cache 中归属于指定机器的策略 ID。

语义边界：

- 只返回已经进入 cache 且当前仍在 `fastcache` 中的策略 ID；
- 不会凭空枚举系统中所有可能的策略；
- `machineID` 不存在时返回 `nil, false`；
- 机器存在但当前没有缓存策略时返回空切片和 `true`；
- 返回结果按字符串排序，保证输出稳定。

因为 `fastcache` 不能枚举 key，所以该函数会扫描 `strategyIDs`，并对每个 key 再用 `cache.HasGet` 判断它是否仍存在、是否归属于目标机器。

## 机器变更流程：`Rebuild`

`Rebuild(machines)` 用于机器扩缩容后重建 hash ring。

流程：

1. 先在锁外调用 `buildRing` 构建新虚拟节点列表；
2. 如果构建失败，直接返回错误，不修改旧 `machines` / `virtualNodes` / cache；
3. 构建成功后加写锁，替换 `machines` 和 `virtualNodes`；
4. 如果新 ring 为空，清空 `fastcache` 和 `strategyIDs`；
5. 否则遍历 `strategyIDs`：
   - 如果旧 `fastcache` 已经没有这个 key，跳过，避免复活已被驱逐的 cache entry；
   - 如果 key 仍存在，则用新 ring 重新计算归属机器，并写入新的 `fastcache`；
6. 替换 cache 和 registry。

`Rebuild` 的 ring 构建在锁外完成，减少长时间阻塞查询；但 cache 刷新需要和 `machines` / `virtualNodes` 保持同一个快照，所以刷新阶段仍在写锁内完成。

## 并发模型

`HashRing` 使用同一把 `sync.RWMutex` 保护这些状态：

- `machines`
- `virtualNodes`
- `cache`
- `strategyIDs`

`fastcache` 自身是并发安全的，但这里仍然放在 `HashRing` 锁下访问，因为需要维护 cache、registry、机器列表和 hash ring 之间的一致性。

## 取舍与限制

### 为什么使用 `fastcache`

`fastcache` 对大量 byte key/value 的缓存更友好，GC 压力低于直接用 `map[string][]byte` 或 `map[string]Machine`。

### 为什么还需要 `strategyIDs` map

因为 `fastcache` 不支持 key 枚举，而 `StrategyIDs` 和 `Rebuild` 都需要知道有哪些策略曾经被缓存过。`strategyIDs` 是保留这些功能的最小辅助结构。

### 已知限制

- `strategyIDs` 仍然是 Go map，会保留观察过的策略 ID；被 `fastcache` 驱逐的 key 会在下一次 `Rebuild` 时被修剪。
- `StrategyIDs` 是 `O(len(strategyIDs))` 扫描。
- `Rebuild` 刷新 cache 的成本也和已观察策略数量相关，并且刷新阶段在写锁内执行。
- 如果策略数量极大或 `Rebuild` 非常频繁，需要针对真实规模做 benchmark，再考虑更复杂的索引或懒失效方案。

## 测试与验证

当前测试覆盖：

- 机器参数校验；
- 权重对应的虚拟节点数量；
- 一致性哈希查找和回绕；
- cache 命中；
- `StrategyIDs` 的空 cache、未知机器、Rebuild 后刷新；
- `Rebuild` 成功刷新 cache；
- `Rebuild` 失败保持旧 cache；
- 机器新增 / 删除后的缓存迁移；
- fastcache miss 后 `Rebuild` 不复活旧 key；
- `FindMachine` / `StrategyIDs` / `Rebuild` 并发场景。

推荐验证命令：

```bash
go test ./...
go test -race -count=1 ./...
go vet ./...
```
