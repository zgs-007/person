## 背景

在 `TwoStagePDRouter` 两阶段 P/D 分离架构下，请求经 Recipe 预处理与可选 Global KV 前缀查询后，先发往 Prefill（P）实例执行预填充并返回首 token 与 `kv_transfer_params`，再由 Router 晚选 Decode（D）实例拉取 KV 缓存并持续解码。过程中当前 Router 采用主动 Push 模式：结合 `/load` 负载快照、代价模型 `cost(q, c)` 与 `QuotaAwarePolicy` 立即挑选 P/D 实例并转发，请求不在 Router 侧按长度分档排队。

## 5W1H分析

| 维度      | 简述                                                                                                                                                                       |
|:---------:| -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **What**  | 为 Router Push 模式增加 P 侧有界等待队列，支持 `off`、`fifo`、`tiered`，并增加逐尝试在途配额管理。**首版只覆盖 P 等待队列**。                                              |
| **Why**   | 满载即拒会损失可等待的请求；全部直推引擎会造成提前绑定和长短请求相互阻塞；旧配额预留表还有提前清空、错误扣减和过期导致的超发缺口。                                         |
| **Who**   | 客户端提交请求；Router 负责等待、准入与派发；PrefixStore 提供前缀命中信息；P 执行预填充；D 接手 KV 并生成回答；运维配置容量与调度参数。                                    |
| **Where** | 在 `TwoStagePDRouter` 内，Recipe 预处理和初始前缀查询之后、真正发送 P 请求之前。主要属于 `serving-scheduler`。                                                             |
| **When**  | P 满额、已有请求排队、D 元数据不可用或启用的 D 背压生效时等待；配额释放、负载更新、新请求入队或周期事件触发重新判断。队满返回 429，排队超时返回 504，无健康 D 时返回 503。 |
| **How**   | 估算成本并分档 → 有界入队 → 加权调度与老化 → 必要时重新查询前缀 → 复核 P 配额和 D 状态 → 登记 `attempt_id` 并派发 → 完成或取消后准确释放。                                 |

## 现有问题

1. **长短混跑队头阻塞与早绑定失衡**

   Router 缺少自己的分档等待队列。保留配额拦截时，所有 P 满额就返回 `503`。直接派发时，短请求可能被过早绑定到某台 P，排在长请求后面，即使另一台 P 先空出来也无法改派。

   比如有两台 Prefill 实例 **P1** 和 **P2**：

   1. 你发来一条短请求。Router 当时看到 P1 的负载更轻，就立即把它发给了 P1。
   2. P1 的引擎队列里已经有一条长请求排在前面。短请求自己很快就能算完，但得先等前面的长请求。这就是**队头阻塞**。
   3. 等待期间，P2 先空出来了。短请求已经进入 P1 的引擎队列，Router 无法把它改派给 P2。结果一台 P 在等活，另一台还有请求积着。这就是**早绑定失衡**。

2. **`QuotaLedger` 无法单独守住 Router 派发硬上限**

   `QuotaLedger`(Router 本地的在途配额预留表) 可能提前清除或扣减仍在途请求对应的预留配额，导致 Router 低估该 P 实例的在途负载。

   比如上限是 `100 ms`，已经派发、还没结束的请求占了 `60 ms`，那下一条需要 `60 ms` 的请求就得等。

   **`QuotaLedger` 的问题是，它可能提前把还没结束的请求从账上划掉。** 举个例子：

   1. Router 把请求 A 派给 P，在本地账本上记了 `60 ms`。
   2. A 还没结束，Router 收到一份较新的 `/load` 快照，里面的排队负载是 `0 ms`。旧账本的 `confirm()` 只看采样时间更新，就把这台 P 的预留清掉了。
   3. 请求 B 也需要 `60 ms`。Router 看到快照是 `0`，账本也是 `0`，就放行了 B。**实际上 A 和 B 都还在途，合计 `120 ms`，超过了 `100 ms`。**

3. **快照老化与 D 侧失效导致的无效预填充**

   Router 手里的负载数据可能已经过时；它也可能先让 P 算完，才发现没有 D 能接着做。

   `/load` 仅在返回显式 `stale: true` 时失效缓存；连续 HTTP 500 或探测超时会无限期沿用旧快照，可能将故障 P 误判为空载。

   现有 `TwoStagePDRouter` 入口只检查 `WorkerRegistry` 中是否有健康 D，未核对 D 池是否存在有效负载快照与可用代价模型；当 D 池快照全失效时仍会先调用一次 P 执行预填充，随后在晚选 D 阶段返回 `503 no_decode_worker`，造成算力浪费与源 KV 悬挂至 `180 s` 超时回收。

## 设计动机

在保持 Router 主动 Push 架构与现有 P→D KV 传输流程不变的前提下，于 `TwoStagePDRouter` 预处理之后、派发 P 之前引入有界分档等待队列与逐尝试在途配额控制，达到三个目的：

- 将“等待位置”留在 Router 侧，通过延迟绑定与短请求优先派发降低长短混跑时的短请求首 token 等待时间；
- 以有效计算代价（区分前缀缓存命中与未命中）而非单纯总 token 数分档，避免高命中长请求被误归慢档；
- 通过独立的逐尝试配额表、快照单调时钟老化与 D 三态门控，在不改动引擎调度与协议的前提下封堵超发与无效预填充。

## 设计方案

### 总体设计

队列插入在 `TwoStagePDRouter` 的“Recipe 预处理 + 初始 Global KV 前缀查询”之后、“调用 P 执行 Prefill”之前。队列不改变 D 侧晚选逻辑，也不改变 P→D 数据面。

```mermaid
flowchart LR
    C["客户端请求"] --> H["HTTP 入口 / PluginAdmission"]
    H --> PREP["Recipe 预处理 + 初始 PrefixStore 查询"]
    PREP --> GATE{"队列模式与统一决策锁"}
    GATE -- "off" --> LEGACY["原 QuotaAwarePolicy::pick_prefill"]
    GATE -- "队空且 P/D 均放行（快路径）" --> GRANT["授予 DispatchGrant<br/>登记 attempt_id 在途额度"]
    GATE -- "P 满额 / 非空队 / D 暂暂停" --> Q{"P 侧有界分档队列<br/>T0 / T1 / T2 / T3"}
    Q -- "占位数 >= queue_size" --> R429["429 prefill_queue_full"]
    Q -- "超 queue_timeout" --> R504["504 request_timeout"]
    Q -- "等超重查阈值" --> REQ["NeedsPrefixRequery<br/>锁外重查并保持队位占位"]
    REQ --> GATE
    Q -- "WDRR / 老化 / 排空 / 回填" --> GRANT
    GRANT --> P["Prefill 实例"]
    P -- "返回 kv_transfer_params<br/>立即释放 attempt_id 额度" --> DSEL["晚选 Decode 实例"]
    DSEL --> D["Decode 实例（拉取 KV 并流式输出）"]
```

### 关键设计决策

1. **按有效计算代价分档，而非单纯按总长度分档**

   Router 按这次 Prefill 预计还要花多少计算时间，把请求放进不同的等待队列。请求的总 token 数相同，前缀缓存命中的多少不同，实际要算的工作量就可能差很多。

   比如，两条请求的输入都是 65,536 个 token：

   | 请求 | 命中的前缀缓存 | 需要新算的 token |
   | ---- | -------------- | ---------------- |
   | A    | 64,512         | 1,024            |
   | B    | 0              | 65,536           |

   按总长度分档，A 和 B 会进同一档。按有效计算代价分档，A 能复用大部分前缀的 KV 缓存，估算耗时较低，就有机会进较轻的一档，更早获得派发机会。

   默认 4 档参考边界以 Q&A 的 `<16K / [16K, 64K) / [64K, 256K) / >=256K` 为锚点，结合各档代表负载换算毫秒边界。

2. **共享 P 池 + WDRR + 老化 + 单 P 排空预留（而非静态按档切分实例池）**

   所有档位共用同一批 Prefill 实例。平时按权重从各档挑请求，某个大请求等太久时，就给它留出一台 P 的派发额度。

   - 共享 P 池。分档发生在 Router 的等待队列里。比如有 4 档请求、2 台 P，这 2 台都可以处理任意一档的请求。
   - WDRR（加权赤字轮转）。Router 轮流看各档队列，按权重给每档补发派发预算，发出一条请求就扣掉它的估算计算代价。默认权重是 8:4:2:1，计算代价较低的档每轮拿到的预算更多。
   - 老化。一条请求如果等得太久，或因为放不下而被跳过太多次，就提高它的派发优先级。
   - 单 P 排空预留。提权后如果还是没有一台 P 装得下它，Router 就选一台最终能容纳它的 P，让已派过去的请求陆续做完，给它腾出足够额度。其他 P 可以继续接请求。

3. **锁外前缀重查置于最终派发承诺前**

   请求在 Router 队列里等久了，就在派给 P 之前再查一次前缀缓存，用最新的命中结果重算代价，再决定能不能发。

   比如，一条请求有 1,000 个输入 token，第一次查到有 900 个能复用缓存，Router 按只需新算 100 个 token 来估价。排队期间，那段缓存可能被回收。重查后如果发现命中变成 0，就得按 1,000 个 token 全部重算来估价，原本有余量的 P 现在可能装不下它。

   - 锁外重查。查 PrefixStore 要走网络。Router 先保留这条请求的队列位置，再松开队列锁去查。等回包期间，其他请求仍然可以入队或派发。

   - 最终承诺前。查完以后，Router 重新拿锁，用新代价检查 P 的可用额度，并复核 D 侧是否放行。两边都满足条件时，才选定 P、登记这次派发的在途额度。重查失败时按零命中估价，额度不够就继续等。

     所以，重查时占的是队列位置，正式获准派发时才占 P 的在途额度。

4. **双上限与断连取消延迟释额**

   双上限。 每台 P 有两个上限，一个是 Router 本地配置的 `local_cap`，一个是 P 自己上报的 `worker_cap`。取较小的那个作为实际派发上限。然后用新请求的估算代价，分别加到 Router 记录的在途额度和 P 的 `/load` 快照里的排队负载上，两边都得过关。

   断连取消延迟释额。 如果客户端断开时请求还没发给 P，Router 可以立刻退回它占的额度。如果已经发出，P 可能还在算。此时 Router 会发 `/abort_requests`，等取消接口返回或超时后，再释放这次派发的额度。这样，下一条请求就不会在取消刚发出、旧请求可能仍在运行时，立刻拿走同一笔额度。

### 请求时序图

```mermaid
sequenceDiagram
    autonumber
    actor C as 客户端
    participant R as TwoStagePDRouter
    participant PS as PrefixStore
    participant Q as PrefillDispatchQueue
    participant QA as SnapshotStore 与 InflightTracker
    participant P as Prefill 实例
    participant D as Decode 实例

    C->>R: POST /v1/chat/completions
    R->>PS: 初始 query_prefix（可选）
    PS-->>R: prompt_tokens, cached_tokens, prefix_match
    R->>Q: acquire_grant(raw_cost, excluded, deadlines)

    alt 健康 D 或 P 为 0
        Q-->>R: Err(NoDecodeWorker / NoPrefillWorker)
        R-->>C: 503
    else 队空且 D 放行且 P 可容纳（快路径）
        Q->>QA: 登记 attempt_id 额度
        Q-->>R: Granted(DispatchGrant)
    else 需排队
        alt occupied_slots >= queue_size
            Q-->>R: Err(QueueFull)
            R-->>C: 429 prefill_queue_full + Retry-After: 1
        else 入队等待唤醒
            opt 等待超过 prefix_requery_after_ms
                Q-->>R: NeedsPrefixRequery(RequerySlotGuard)
                R->>PS: 锁外重查（失败则清零命中）
                R->>Q: 归还占位并按新命中重新准入
            end
            Q->>QA: 锁内复核 D 闸门与 P 双上限，登记 attempt_id
            Q-->>R: Granted(DispatchGrant)
        end
    end

    alt 排队超时 / 发送前断连 / Worker 复核失败
        R->>QA: 退票释放 attempt_id（不发 P）
        R-->>C: 504 或结束连接
    else 承诺发送 P
        R->>P: POST /v1/chat/completions (max_tokens=1)
        alt P 正常返回
            P-->>R: token JSON + kv_transfer_params
            R->>QA: 立即释放 attempt_id 额度并唤醒队列
            R->>D: 晚选 D 并转发（透传 kv_transfer_params）
            D-->>R: 流式/非流式输出
            R-->>C: 响应完成
        else P 返回安全可重试错误（429+Retry-After / 503）
            R->>QA: 立即释放旧 attempt_id，原 P 加入 excluded
            Note over R,Q: 按原 orig_enqueued_at 与 queue_deadline 保序回插重试
        else 客户端断连 / P 上游连接中断 / 超时
            R->>P: POST /abort_requests
            Note over R,QA: 待 /abort_requests 完成或超时后释放 attempt_id
        end
    end
```

### 请求与资源生命周期状态机

```mermaid
stateDiagram-v2
    [*] --> GrantedPendingDispatch: ① 队空，走快路径授予许可
    [*] --> Queued: ② P 满额、队列非空或 D 暂停派发

    Queued --> PrefixRequerying: ③ 等待超过重查阈值，保留队位
    PrefixRequerying --> Queued: ④ 重估后暂不能派发，保序回队
    PrefixRequerying --> GrantedPendingDispatch: ⑤ 重估后通过 P/D 检查，授予许可
    PrefixRequerying --> RejectedOrCancelled: ⑥ 重查时超时或断连，释放队位
    Queued --> RejectedOrCancelled: ⑦ 队满 429、等待超时 504、断连、Router 排空或无健康 D
    Queued --> GrantedPendingDispatch: ⑧ 选定 P，登记 attempt_id 并预留额度

    GrantedPendingDispatch --> RejectedOrCancelled: ⑨ 发送前取消或复核失败，立即退回额度
    GrantedPendingDispatch --> PrefillInFlight: ⑩ 承诺发送给 P，绑定 AbortGuard

    PrefillInFlight --> Queued: ⑪ P 返回可安全重试的拒绝，释放额度后保序回队
    PrefillInFlight --> Failed: ⑫ 不可重试错误、断连或超时，取消返回或超时后释放额度
    PrefillInFlight --> PrefillDonePendingDecode: ⑬ P 正常完成，立即释放额度并唤醒队列

    PrefillDonePendingDecode --> DecodeActive: ⑭ 选定 D，发起解码
    PrefillDonePendingDecode --> Failed: ⑮ 无可用 D，P 侧源 KV 由 180 秒延迟回收兜底

    DecodeActive --> Completed: ⑯ 响应完成
    DecodeActive --> Failed: ⑰ D 失败或客户端断连，取消并释放 D 侧预留
```

### 6. 目录结构与伪代码

#### 目录结构

- [拟新增] `router/src/routers/http/prefill_queue.rs`：分档等待队列、`DispatchInflightTracker`、`RequerySlotGuard`、WDRR/老化/排空预留、三态 D 门控、事件派发循环及单元测试。
- [拟修改] `router/src/routers/http/mod.rs`：在 `recipe` 特性下导出 `prefill_queue` 模块。
- [拟修改] `router/src/routers/http/two_stage_pd_router.rs`：接入 `PrefillDispatchQueue`、锁外前缀重查循环、`429 prefill_queue_full` 响应、保序重试回插、排空/恢复联动及断连/上游异常延迟释额。
- [拟修改] `router/src/backend/plugin/lifecycle.rs`：`AbortGuard` 新增 `hold_until_abort_complete`，用于在 `/abort_requests` 结束前保持 P 在途配额。
- [拟修改] `router/src/policies/quota_aware.rs`：`SnapshotStore` 新增逐实例 `received_at`（`merge_at`）、读取时 `max_stale_ms` 实时过期校验、`update_notify` 唤醒、`model_version` 与 `QuotaAwareOps` 辅助方法；保留原 `pick_prefill` / `pick_decode` 兼容 `off` 模式。
- [拟修改] `router/src/core/worker_registry.rs`：`start_snapshot_monitor` 在单个 worker 轮询完成时记录 `received_at` 并注入 `snapshot_max_stale_ms`。
- [拟修改] `router/src/config/types.rs`、`router/src/config/validation.rs`、`router/src/main.rs`：新增队列、分档、D 背压、轮询与快照老化配置、CLI 参数及启动合法性校验。
- [拟修改] `router/src/metrics.rs`：注册并暴露队列深度、等待耗时、事件计数、在途配额及 D 背压 Prometheus 指标。
- [已有/拟修改] `router/tests/rust/two_stage_pd.rs`、`router/tests/rust/quota_aware_policy.rs`：复用假实例补充端到端调度、重查、老化、过载、断连、重试与校验回归用例。

#### 关键流程伪代码

**流程一：统一获取派发许可与锁外前缀重查**

```text
# 同时需要多把锁时，固定按这个顺序拿锁。
# 队列状态锁 → 策略选择锁 → 在途表锁。网络请求放在锁外。
# queue_state -> policy_selection -> inflight_tracker

# orig_enqueued_at 是原入队时间，重试仍沿用它来保持排队顺序。
# queue_deadline 是排队截止时间，deadline 是整个请求的截止时间。
acquire_prefill_for_attempt(req, excluded, orig_enqueued_at, queue_deadline, deadline):
    requery_guard = None       # 第一次申请时，还没有前缀重查占位凭证。

    loop:                      # 重查完成后回到这里，用新代价再申请一次。
        outcome = prefill_queue.acquire_grant(
            req.raw_cost, excluded, orig_enqueued_at,
            # raw_cost 带着总 token 数、命中 token 数等估价信息。
            # excluded 是本次要跳过的 P，例如上一次明确拒绝的实例。

            req.last_prefix_query_at, queue_deadline, deadline,
            # 最近一次前缀查询时间用来判断是否需要重查。
            # 两个截止时间用来限制等待和查询。

            is_retry=(attempt > 0), requery_guard
            # attempt 是当前尝试的序号。重查后再申请时，带回保留的队位凭证。
        )

        match outcome:         # 根据队列给出的结果走不同分支。
            Ok(Granted(grant)) =>
                return Ok(grant)
                # 已选好 P，并按 attempt_id 留好额度。
                # 把许可交给调用方，进入发送 P 的流程。

            Ok(NeedsPrefixRequery(guard)) =>
                # 先保留队列槽位。此时还没为请求预留 P 额度。
                remaining = min(queue_deadline, deadline) - now()
                # 用较早的截止时间减去当前时间，算出还能查多久。

                if remaining <= 0:
                    guard.mark_timeout()   # 标记超时，归还队位并记一次超时。
                    return Err(504)       # 时间已经用完，结束这条请求。

                res = timeout(remaining, PrefixStore → query_prefix(req))
                # 在锁外发网络请求，最多等 remaining 这么久。

                match res:
                    Ok(Some(match_info)) => req.update_prefix(match_info)
                    # 查到结果，用新的命中信息替换旧信息。

                    Ok(None) => req.clear_prefix()
                    # 查询已结束但没拿到可用结果，清除旧命中，
                    # 下一轮按零命中重新估价。

                    Err(timeout) =>
                        guard.mark_timeout()
                        return Err(504)
                        # 查询本身耗尽了剩余时间，归还队位并结束。

                req.last_prefix_query_at = now()
                # 更新最近查询时间，下次判断重查时用这个时间。

                requery_guard = Some(guard)
                # 把仍然保留的队位凭证带入下一轮 acquire_grant。
                # 重新检查时才决定继续排队，还是授予 P 派发许可。

            Err(err) =>
                return Err(err)  # 队满、无健康实例等错误直接交回调用方。
```

**流程二：事件驱动派发主循环（空队 D 跟踪、超时终态送达与双上限准入）**

```text
dispatch_pass():
    grants_to_send = []        # 暂存派发许可或前缀重查通知。
    failures_to_send = []      # 暂存要交给等待请求的失败结果。

    lock(queue_state):         # 开始在同一把锁下读写队列状态。
        if not queue_state.draining:
            # Router 正在停机排空时，这轮就跳过正常派发。

            if not queue_state.is_empty():
                purge_cancelled_and_expired(queue_state, failures_to_send)
                # 先移除取消或超时的等待项，并收集要送达的错误。

            d_gate = evaluate_d_gate_locked(queue_state)
            # 检查 D 是否允许继续派 P。空队时也检查，
            # 例如在队列为空时及时记录 D 从背压中恢复。

            if not queue_state.is_empty():
                # 清理后还有等待项，才需要对这些请求做决定。

                match d_gate:
                    NoHealthyDecode => fail_all_queued(failures_to_send, 503)
                    # 健康 D 已经为零，让等待请求以 503 结束。

                    WaitingDecodeMetadata | Backpressured => {}
                    # D 调度数据暂缺，或 D 背压生效。
                    # 本轮保留等待项，暂停向 P 派发。

                    Open =>
                        refresh_estimates_and_migrate_tiers(queue_state)
                        # 重新估价。如果代价跨了分档边界，就迁到相应档位。

                        reconcile_drain_binding(queue_state)
                        # 更新给长请求安排的单 P 排空预留。

                        while count < max_dispatch_per_wakeup:
                            # 限制一次唤醒最多处理多少项。计数更新在伪代码中省略。

                            item = try_dispatch_one_locked(queue_state)
                            # 按 WDRR、老化、排空和回填规则尝试推进一个等待项。
                            # 得到的结果可以是派发许可，也可以是重查通知。

                            if item is None: break
                            # 当前已经挑不出可以推进的请求，结束本轮扫描。

                            grants_to_send.push(item)
                            # 先把结果收起来，解锁后再通知对应的请求。

    unlock(queue_state)        # 队列决策结束，释放锁。

    for (tx, err) in failures_to_send:
        tx.send(Err(err))
        # tx 是通知某条等待请求的内部通道。
        # 先交付超时等终态结果，即使清理后队列已经空了也要送达。

    for (tx, outcome) in grants_to_send:
        if tx.send(Ok(outcome)) fails:
            # 例如许可刚准备好，接收方就超时或断连了。

            release_grant_or_requery_slot(outcome)
            # 发不出去的是派发许可，就退回 P 额度。
            # 发不出去的是重查通知，就归还保留的队列槽位。

            wake_dispatcher()
            # 刚归还的资源可能够另一条请求使用，唤醒派发器再检查。
```

**流程三：锁内选 P 与双上限/独占准入**

```text
# cost 是这条请求的估算 Prefill 代价，单位为 ms。
# excluded 是重试时要跳过的实例。
# blocked_p 是当前请求要避开的 P，例如正在给另一条长请求排空的实例。
try_pick_prefill_locked(cost, excluded, blocked_p):
    lock(policy.selection_lock):
        # 串行做策略选择。这一步由持有队列锁的调用方进入。

        lock(inflight_tracker):
            # 读取在途额度和写入新预留在同一临界区完成。

            for p in healthy_p_with_fresh_snapshot_and_model(excluded, blocked_p):
                # 遍历健康、快照有效、代价模型可用的 P，同时应用排除条件。

                if inflight_tracker.has_exclusive_oversized(p): continue
                # 这台 P 已被超大请求独占，跳过它。

                eff_limit = min(p.snapshot.compute_quota_limit, local_cap)
                # 取 P 上报的上限和 Router 本地上限中较小的那个。

                local_ms = inflight_tracker.sum_for(p)
                # Router 自己为这台 P 留出、还没归还的额度总和。

                snap_ms = p.snapshot.pending_compute_quota
                # 这台 P 上一次报告的排队计算负载。

                if local_ms + cost <= eff_limit and snap_ms + cost <= eff_limit:
                    # 两份负载各自加上新请求代价，两次检查都要过关。
                    # 例如上限 80，25 + 50 = 75，20 + 50 = 70，可以派。

                    normal_fit.push((p, max(snap_ms, local_ms)))
                    # 把这台 P 放进普通候选。取两份负载中较大的值做排序分数。

                else if cost > eff_limit and local_ms == 0
                        and snap_ms == 0 and p.snapshot.running_requests == 0:
                    # 请求本身比上限还大，走独占例外。
                    # Router 在途、P 快照积压和 P 正在运行的请求数都必须为零。

                    oversized_exclusive.push((p, 0.0))
                    # 收进超大请求的独占候选名单。

            picked = tie_round_robin(argmin(normal_fit or oversized_exclusive))
            # 优先从普通候选里选，普通候选为空才看独占候选。
            # 选分数最低的 P，有多个并列时轮转。
            # 两个名单都为空时应返回 None，原伪代码省略了这个分支。

            permit = inflight_tracker.reserve(picked, cost, exclusive=(normal_fit.is_empty()))
            # 给这次尝试登记 attempt_id 和 cost。
            # 若选的是独占候选，就同时标记该 P 被独占。

            return Some(DispatchGrant(picked, permit))
            # 把选中的 P 和已预留的额度封成许可，交回调用方。
```

### 7. 对外接口

#### 接口清单

本方案不新增跨实例 HTTP 端点，对外接口体现在 Router 启动 CLI 配置、客户端 HTTP 错误契约与 Prometheus 指标：

| 接口名称                                  | 调用方 → 被调用方      | 输入                      | 输出                                               | 异常处理                                                                                                                                    |
| ----------------------------------------- | ---------------------- | ------------------------- | -------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| Router 启动参数（`--prefill-queue-*` 等） | 运维/部署脚本 → Router | CLI 参数 / `RouterConfig` | 启用并校验队列参数                                 | 非法组合（如非 `quota_aware` 开启队列、非 `quota_aware` D 策略开启背压、`max_concurrent_requests <= queue_size`）启动直接报错退出           |
| HTTP 入口过载/超时响应                    | Client → Router        | OpenAI 兼容推理请求       | 正常流式/非流式响应                                | 队列满返回 `429`（`Retry-After: 1`、`error.code = "prefill_queue_full"`）；排队超时返回 `504`（`request_timeout`）；无健康 D/排空返回 `503` |
| Prometheus `/metrics` 新增指标            | 监控采集端 → Router    | `GET /metrics`            | 队列深度、等待时长、事件计数、在途配额、D 背压指标 | 仅观测暴露，不影响转发链路                                                                                                                  |

#### 关键 CLI 配置项（消费者：`REQ-SRV-16` 部署脚本与运维）

- `--prefill-queue-mode <off|fifo|tiered>`（默认 `off`；切回 `off` 即完全回退）
- `--prefill-tier-key <effective_cost|total_length>`（默认 `effective_cost`）
- `--prefill-queue-size <N>`（默认 `256`；校验要求 `max_concurrent_requests > queue_size`，设 `0` 时作为满额即拒对照）
- `--prefill-queue-timeout-ms <ms>`（默认 `30000`，须在 `(0, request_timeout_secs * 1000]`）
- `--prefill-dispatch-quota-cap-ms <ms>`（可选，默认取各 P 上报的 `compute_quota_limit`；实配与 `worker_cap` 取较小值）
- `--prefill-tier-boundaries-tokens` / `--prefill-tier-boundaries-ms` / `--prefill-tier-weights` / `--prefill-tier-aging-ms` / `--prefill-max-skip-count` / `--prefill-base-quantum-ms`
- `--prefill-prefix-requery-after-ms <ms>`（可选；排超阈值触发锁外重查再准入）
- `--prefill-d-backpressure-enabled`（默认 `false`；启用时启动校验强制要求 `--decode-policy quota_aware`）及 KV/序列触发与恢复迟滞水位
- `--quota-load-poll-interval-ms <ms>`、`--quota-snapshot-max-stale-ms <ms>`（读取时单调时钟过期阈值）

#### 关键观测指标与资源归属

- 指标：`vllm_router_prefill_queue_depth{tier}`、`vllm_router_prefill_queue_wait_seconds{tier, outcome}`、`vllm_router_prefill_queue_events_total{tier, event}`、`vllm_router_prefill_inflight_quota_ms{worker}`、`vllm_router_prefill_queue_d_backpressure_pauses_total`、`vllm_router_prefill_queue_d_backpressure_active`、`vllm_router_prefill_queue_d_backpressure_duration_seconds`。
- 资源归属：`PrefillAttemptPermit` 由 `PrefillDispatchQueue` 创建并交由 `RequestLease` 持有；正常完成或安全重试拒绝时立即释放；触发 `/abort_requests` 时移交 `AbortGuard` 持至取消回包或超时释放。`RequerySlotGuard` 由队列创建并交由请求任务跨重查持有，确保槽位与终态计数严格守恒。

## 遗留问题

### 待确认的遗留问题

1. 问题：不同模型与硬件规格下，默认 4 档毫秒边界 `tier_boundaries_ms`、默认权重 `tier_weights`、单 P 派发硬上限 `dispatch_quota_cap_ms` 及老化阈值 `tier_aging_ms` 的推荐出厂值尚未标定。

   确定方法：在阶段二真机 A/B/C 对照中，基于真实拟合 `cost_model` 与生产流量轨迹校准并写入正式文档。

2. 问题：缓存由冷变热（入队时零命中、排队期间 `PrefixStore` 出现高命中）时，当前“仅当旧估价下 P 可接纳才触发重查”不会主动触发限频重查。是否需要在后续版本为久候队头增加限频热探测重查，待确认。

3. 问题：`--prefill-queue-mode off` 时，若启动参数同时传入 `--decode-policy round_robin --prefill-d-backpressure-enabled`，当前为便于一键切 `off` 回退未在 `off` 下报错；是否要求全模式严格拒绝该组合，待评审确认。
