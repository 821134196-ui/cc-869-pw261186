# 可持久化延迟任务中间件（演示 / 可验证实现）

零第三方依赖，仅用 Python 标准库实现的延迟任务（延时消息）中间件。支持任务改期、取消、
领取、执行的完整生命周期，用 SQLite 持久化，用可调虚拟时钟驱动竞态、跨日与重启样例，
并内置**两种可插拔调度队列**的同负载对比，用来在“触发时间优先级”和“取消及时性”这对
互相影响的目标之间做可验证的选择。

## 运行

```bash
python3 -m delayq                 # 默认 http://127.0.0.1:8000
python3 -m delayq 0.0.0.0 8011    # 自定义地址
# 测试与基准
python3 -m unittest delayq.tests -v
python3 -m delayq.benchmark
```

打开浏览器访问服务地址，页面分为 6 个区：虚拟时钟与队列切换、任务操作、队列指标、
竞态时序泳道、一键场景、两种队列基准对比。

## 需求与实现对照

| 需求 | 实现位置 | 关键做法 |
| --- | --- | --- |
| 可持久化 | `store.py` | SQLite（WAL）任务表 + 事件日志；任务表是唯一事实来源，内存队列每次启动从表重建 |
| 同一任务改触发时刻 | `engine.reschedule` | 每次改期 `version+1`，新版本入队，旧版本靠版本围栏拦截 |
| 同一任务可取消 | `engine.cancel` | SCHEDULED/READY/CLAIMED 可取消；EXECUTING 起拒绝 |
| 即将取出的旧计划能被拦下 | `engine.tick` + 队列条目版本 | 队列条目带 `version`，到期取出时与 DB 当前 version/state 权威比对，不符则记 `STALE_INTERCEPTED` |
| 已进入执行返回确切状态 | `engine.cancel/start` 冲突路径 | 抛 `Conflict` 并携带任务当前状态，HTTP 返回 409 + 完整任务体 |
| 可调时钟 | `clock.py` | 暂停/步进/倍速/设定；重启强制暂停，保证演示确定性 |
| 跨日样例 | `scenarios.cross_day` | 时钟拨到 23:59:30，预约次日 00:00:10，步进跨午夜，断言准时到期 |
| 重启样例 | `scenarios.restart_recovery` + `server /api/restart` | 同一 DB 重建引擎；CLAIMED 过租约回收 READY，失联 EXECUTING 判 FAILED |
| 预约/取消/领取/执行竞态时序展示 | `static/` + 事件日志 | 每个状态迁移写事件，页面按任务画泳道，按虚拟时间排列 |
| 两种调度队列的可验证选择 | `queues.py` + `benchmark.py` | 同一份离线脚本驱动两队列，校验交付集合等价后量化对比 |

## 任务状态机

```
SCHEDULED ──到期──▶ READY ──claim──▶ CLAIMED ──start──▶ EXECUTING ──complete──▶ SUCCEEDED/FAILED
    │                 │                  │                                     
    └────cancel───────┴────────cancel────┘  (EXECUTING 起 cancel 被拒，返回确切状态)
CLAIMED 租约过期 ──▶ READY（LEASE_RECOVERED）
EXECUTING 租约过期且重启 ──▶ FAILED（WORKER_LOST）
终态：SUCCEEDED / FAILED / CANCELED
```

## 两种调度队列的取舍（本项目要回答的核心问题）

两者实现同一接口、由同一引擎驱动，**正确性等价**（基准会断言有效交付集合一致），
差异只在性能/时效特征：

### 1. 最小堆 + 惰性删除（`HeapQueue`）
- 堆顶永远是最早到期，`push/pop O(log n)`，**严格保证触发时间优先级**（逆序 0）；
- 取消/改期只更新索引，不摘除堆内旧条目；旧条目滞留到原触发时刻才被版本围栏识别清理；
- 后果：取消及时性差，物理堆规模随取消速率膨胀，产生 `STALE_INTERCEPTED` 与清理延迟。

### 2. 时间轮 + 位置索引（`WheelQueue`）
- 槽粒度 `WHEEL_TICK=0.5s`、120 槽，`task_id -> (槽, 下标)` 索引；
- 取消/改期经索引 **O(1) 即时摘除**，物理槽零残留，无滞留、无 STALE 事件；
- 代价：同一槽内不维护全局顺序，**触发优先级只精确到槽粒度**，亚秒级同槽任务可能逆序交付。

### 基准实测（默认 240s 负载，固定种子，取消率 8%、改期率 5%）

| 指标 | 最小堆 | 时间轮 | 含义 |
| --- | --- | --- | --- |
| 有效交付集合 | 421 | 421 | 正确性等价 |
| 交付相邻逆序 | 0 | 81 | 堆严格优先；轮有同槽逆序 |
| 旧计划拦截次数 | 1451 | 0 | 堆惰性残留；轮即时摘除 |
| 即时摘除次数 | 0 | 1536 | 轮的取消及时性 |
| 结束物理条目 | 132 | 47 | 轮内存占用更小 |
| 取消→清理平均延迟 | ~11.4s | 0 | 堆的取消不及时 |

**选择规则（基准 `verdict` 字段给出）**：取消/改期频繁、内存敏感、能接受槽粒度排序 → 时间轮；
取消稀少、要求严格最早到期优先、能接受旧条目惰性滞留 → 最小堆。当前负载两者各有胜负，判为 `tradeoff`。

## 关键不变量与并发说明

1. **DB 是唯一事实来源**，内存队列只存“到期通知条目 `(task_id, fire_at, version)`”，崩溃可重建。
2. **版本围栏**：改期即 `version+1`，任何旧版本条目到期都会在 `engine.tick` 被拦截，绝不会误执行。
3. **EXECUTING 不可逆**：进入执行后取消/改期一律 409，并回传任务确切状态。
4. 引擎所有写操作在同一把 `RLock` 下，配合 SQLite 原子 `UPDATE`，领取/取消串行化，无并发漏洞。
5. 租约（120 虚拟秒）保证 worker 宕机后任务可回收，不会永久卡在 CLAIMED/EXECUTING。

## 目录结构

```
delayq/
  clock.py       可调虚拟时钟
  store.py       SQLite 持久化（任务/事件/meta）
  queues.py      HeapQueue 与 WheelQueue（同接口）
  engine.py      状态机、版本围栏、租约、重启恢复、指标
  benchmark.py   确定性同负载对比与选择规则
  scenarios.py   竞态/跨日/重启场景脚本
  server.py      标准库 HTTP 服务 + 后台 dispatcher
  static/        时序演示页面
  tests.py       15 个不变量测试
```
