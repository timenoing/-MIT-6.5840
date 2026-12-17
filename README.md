# MIT 6.5840（6.824）分布式系统实验

MIT 6.5840（原名 6.824）分布式系统课程 Lab 的个人实现仓库，基于官方 2024 版骨架代码。**当前已完成 Raft 部分（Lab 3A / 3B / 3C 相关实现与调试）**，其余实验保留骨架，后续逐步补齐。

## 实现状态

| 实验 | 内容 | 状态 |
|---|---|---|
| Lab 1 | MapReduce | 骨架（未实现） |
| Lab 2 | Raft 基础（选举、日志复制） | 骨架（未实现） |
| **Lab 3A** | Raft 领导者选举与心跳 | 已实现 |
| **Lab 3B** | Raft 日志复制与一致性检查 | 已实现 |
| **Lab 3C** | 持久化与重启恢复（含不可靠网络场景） | 持久化已实现，测试调试中 |
| Lab 4 | Fault-tolerant KV（kvraft） | 骨架 |
| Lab 5 | Sharded KV（shardkv） | 骨架 |

## Raft 实现要点（`src/raft/raft.go`）

- **角色状态机**：Follower / Candidate / Leader 转换（`becomeFollower`、`startElection`、`becomeleader`），任期递增与投票记录。
- **选举**：随机化选举超时（`ticker` + `startElection`），`RequestVote` 按“任期优先 + 日志新旧”比较决定是否投票，并处理高任期回复以快速收敛。
- **日志复制**：`AppendEntries` 进行日志一致性检查、冲突回退与截断，Leader 维护各 peer 的 `nextIndex` / `matchIndex` 并推进 `commitIndex`。
- **持久化**：`persist` / `readPersist` 通过 `labgob` 保存 `currentTerm`、`votedFor`、`log`；重启后恢复状态。
- **应用层**：`applyCh` 与 `Start` 将已提交日志送入状态机；`GetState` 供上层查询任期与领导状态；预留 `Snapshot` 接口（3D 方向待完善）。
- **并发控制**：`sync.Mutex` 保护共享状态，条件变量驱动 ticker / apply / 心跳循环；`Kill` 安全退出所有后台 goroutine。

## 目录结构

```text
src/
├── raft/            # Raft 核心实现（raft.go 约 22KB）与测试
├── labrpc/ labgob/  # 课程提供的 RPC 与编码库
├── kvraft/          # Lab 4 骨架
├── shardkv/         # Lab 5 骨架
├── shardctrler/     # 分片配置服务骨架
├── mr/ mrapps/      # MapReduce 骨架
├── main/            # 课程测试入口与测试数据
└── porcupine/       # 线性一致性检查器
```

## 运行测试

需要 Go 环境与课程提供的测试依赖（按官方实验说明配置 `GOPATH` / `go.mod`）。

```bash
cd src/raft
go test -run 3A     # 选举
go test -run 3B     # 日志复制
go test -run 3C     # 持久化
go test -race       # 竞态检查（耗时较长）
```

> 测试依赖课程实验环境；不同学期的测试命令可能略有差异，以官方说明为准。

## 后续计划

- [ ] 补齐 Lab 4（kvraft）与 Lab 5（shardkv）
- [ ] 补全 Lab 3D 快照测试
- [ ] 补充各实验的设计说明与测试结果截图

## 说明

本仓库中的 `labrpc`、`labgob`、`porcupine`、各实验测试文件与骨架代码版权归 MIT 6.5840 课程所有，仅包含个人完成的实验代码用于学习记录。
