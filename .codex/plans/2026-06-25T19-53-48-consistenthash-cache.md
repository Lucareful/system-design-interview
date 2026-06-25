# Plan: 2026-06-25T19-53-48-consistenthash-cache

## Meta

- status: `done`
- created_at: `2026-06-25T19-53-48`
- updated_at: `2026-06-25T23-09-37`

## Parent Objective

- top-level user request: 为 `consistenthash` 的策略 ID 到机器查找增加缓存，避免重复 `sort.Search`；新增策略时才计算归属；机器新增或删除时同步更新缓存。
- intended workspace end-state: `HashRing` 对已查询策略 ID 提供缓存命中路径；`Rebuild` 成功后基于新机器环刷新已有缓存，失败时保持旧环与旧缓存不变。

## Goal

- final workspace outcome to achieve: 在保持一致性哈希环语义、并发锁保护和现有校验行为的前提下，新增策略归属缓存并用 Go 测试覆盖命中与机器变更更新。

## Acceptance Criteria

- what must be true for this objective to count as done: 重复查询同一策略 ID 时优先走缓存；首次查询仍按 ring 计算并写入缓存；机器列表成功 `Rebuild` 后，缓存中已有策略 ID 重新映射到新 ring；`Rebuild` 失败不污染缓存；`go test ./...` 通过。

## Scope

- in scope: `consistenthash.go` 与 `consistenthash_test.go` 中缓存状态、缓存刷新、相关测试。
- out of scope: 改公开 API、引入外部缓存、持久化策略映射、复杂性能基准。

## Milestones

- [x] M1. 建模与测试红灯
  - objective: 明确缓存生命周期并先写失败测试。
  - in scope: 阅读现有 HashRing/测试；添加缓存命中、Rebuild 刷新缓存、Rebuild 失败保持缓存测试。
  - deliverable or evidence: 目标测试在未实现缓存时失败，失败原因指向缺失缓存字段/行为。
  - verification required: `go test ./...` 或定向 `go test -run ...` 看到预期失败。
  - status note: 已补缓存命中、Rebuild 刷新/失败保持/清空、防御性拷贝、并发查找测试；`go test ./...` 红灯为 `ring.cache undefined`。

- [x] M2. 最小实现
  - objective: 增加受 `mu` 保护的策略归属缓存，并让 `FindMachine`/`Rebuild` 维护它。
  - in scope: `HashRing` 增加 cache map；首次 miss 计算并缓存；Rebuild 成功后 remap 缓存键。
  - deliverable or evidence: 新测试从红灯转绿。
  - verification required: 定向测试通过。
  - status note: 已实现 `cache map[string]Machine`、double-check locking、无锁 ring 查找 helper、Rebuild cache remap；`go test ./...` 和 `go test -race ./...` 已通过。

- [x] M3. 全量验证与代码审查
  - objective: 运行完整 Go 测试并做最终 diff/行为审查。
  - in scope: `go test ./...`、检查并发/缓存生命周期、必要时调整。
  - deliverable or evidence: 测试输出和审查结论。
  - verification required: `go test ./...` exit 0。
  - status note: 完成态 reviewer 复核无 Critical/Important；最终 `go test ./... && go test -race -count=1 ./...` exit 0。


- [x] M4. 将 cache 存储替换为 fastcache
  - objective: 使用 `github.com/VictoriaMetrics/fastcache` 替代 `map[string]Machine` 作为策略归属缓存的值存储。
  - in scope: 增加依赖；将 cache 值编码为 `strategyID -> machineID`；保留 `strategyIDs` key registry 以支持 Rebuild 刷新和 StrategyIDs 扫描；更新测试。
  - deliverable or evidence: 行为测试覆盖 cache 命中、Rebuild 刷新、StrategyIDs；编译期确认 cache 字段使用 fastcache；验证通过。
  - verification required: 先看红灯；实现后运行 `go test ./...`、`go test -race -count=1 ./...`、必要时 `go vet ./...`。
  - status note: 已实现 `*fastcache.Cache` + `strategyIDs` registry；cache 值存 machine ID；Rebuild 过滤已 miss/驱逐 key；完成态 reviewer 无 Critical；最终 `go test ./...`、`go test -race -count=1 ./...`、`go vet ./...` 通过。


- [x] M5. 清理 fastcache 重构后的冗余逻辑
  - objective: 在不改变 cache/Rebuild/StrategyIDs 语义的前提下删掉冗余代码。
  - in scope: 删除单用 `rebuildCache` helper、复用 `findMachineByID`、删除 nil cache 防御和测试类型断言、简化 Rebuild 解锁路径。
  - deliverable or evidence: 代码更集中，冗余 helper/分支/测试 import 已移除。
  - verification required: `go test ./...`、`go test -race -count=1 ./...`、`go vet ./...`。
  - status note: 已完成并通过验证。


- [x] M6. README 设计说明
  - objective: 将一致性哈希、fastcache、strategyIDs registry、Rebuild 与并发模型沉淀成 README。
  - in scope: `README.md` 设计思路、流程、取舍、限制、验证命令。
  - deliverable or evidence: `README.md` 已创建，内容与当前代码行为一致。
  - verification required: `go test ./...`、`go test -race -count=1 ./...`、`go vet ./...`。
  - status note: 写 README 前发现并修复 `StrategyIDs(nil)` 与 `FindMachine` miss 写锁回归；README 完成后验证通过。

## Reviewer Consultations

- R4
  - milestone: M4
  - question or decision under review: fastcache 不支持 key 枚举，是否用 fastcache 存值 + strategyIDs registry 维持 Rebuild/StrategyIDs 语义。
  - consultation status: completed
  - outcome: reviewer 确认 fastcache 不支持 key 枚举时需要 strategyIDs registry；要求 Rebuild 只刷新旧 fastcache 仍命中的 key，避免复活被驱逐条目；已按此实现。

- R1
  - milestone: M1
  - question or decision under review: 是否采用“缓存 miss 计算 + Rebuild 成功时 remap 已缓存 strategyID”的最小模型。
  - consultation status: completed
  - outcome: 审查建议继续，但明确 `FindMachine` 不能在 `RLock` 下写 map，应使用 double-check locking；建议提取无锁 helper 供 `FindMachine`/`Rebuild` 共用；建议对 `machines` 做防御性拷贝以稳定 cache 语义；最终验证增加 `go test -race ./...`。

## Current Status

- active milestone: none
- next action: 向用户汇报 README 结果。
- blockers: 无。

## Task-Local Decisions

- 缓存只保存已经查询过的 strategyID；未出现过的 strategyID 不预计算。
- Rebuild 成功后不简单清空缓存，而是对已缓存 strategyID 使用新 ring 重新计算，满足“机器新增或删除时 cache 对应更新”。
- Rebuild 失败时旧 ring 与旧 cache 都保持不变。
- `FindMachine` miss 使用 RLock 查缓存、Lock double-check 后计算并写缓存，避免在读锁下写 map。
- 按用户反馈，外部修改传入/返回的 `machines` slice 视为调用方责任；不保留防御性拷贝，避免冗余设计。

## Final Outcome

- result: 已将 HashRing cache 替换为 `github.com/VictoriaMetrics/fastcache`；cache 存 `strategyID -> machineID`，用 `strategyIDs` registry 支持 StrategyIDs/Rebuild 遍历；Rebuild 不复活 fastcache miss/驱逐 key；后续清理了冗余 helper/分支/测试断言，并新增 README 设计说明。
- verification summary: `go test ./...` 通过；`go test -race -count=1 ./...` 通过；`go vet ./...` 通过；README 完成后同样通过上述验证。
- remaining risk: `strategyIDs` registry 仍是 Go map，evicted key 到 Rebuild 前可能保留；Rebuild 在写锁内按 registry 刷新 cache，成本随已观察 strategy 数量增长。
- final status: done
