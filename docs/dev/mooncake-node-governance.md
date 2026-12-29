# Mooncake 节点治理与卸载门禁

GPUWorks 的 Mooncake 治理模块负责在节点维护和卸载前通过 Mooncake master 排空该节点的 segment。它只做控制面治理：vLLM、`mooncake_client`、master 与 segment 之间的数据面不经过本模块，也不经过 GPUWorks 网关。

模块编进 server 二进制，默认关闭；在 `server.yaml` 的 `extensions.mooncake` 一节配置后启用。第一期只支持安全模式：segment 必须由成功的 drain job 覆盖后才能通过节点卸载门禁，不提供允许丢弃缓存的不安全快速模式。

## 配置

```yaml
extensions:
  mooncake:
    mode: enforce                 # off（默认）或 enforce
    reconcile_interval: 10s
    pools:
      - name: primary
        master_url: http://mooncake-master.example:9003
        timeout: 5s
        drain_timeout: 30m
        max_concurrency: 4
        target_segments: []       # 留空由 master 选择；非空时运行时只保留当前可用的目标
        protected_nodes:
          - 00000000-0000-0000-0000-000000000001
        node_segments:            # 静态归属；segments 精确匹配名字，hosts 忽略端口
          - node: 00000000-0000-0000-0000-000000000002
            hosts:
              - storage-node-2.example
              - 10.0.0.12
            segments:
              - segment-a
        foreign_segments:         # 显式声明非 GPUWorks 管理的外部 segment
          - external-client-segment
```

- `master_url` 只接受不带凭据、查询参数和 fragment 的 `http`/`https` 地址。Mooncake 0.3.14 的控制接口本身不认证，应只让 GPUWorks server 从受控网络访问 master。
- `mode` 缺省或为空是 `off`：不注册 API、不挂菜单、不运行控制循环，节点行为与没有模块时一致。`enforce` 至少需要一个池。
- `reconcile_interval` 为 1 秒到 5 分钟，默认 10 秒。`timeout` 为 500 毫秒到 2 分钟，默认 5 秒。`drain_timeout` 为 1 秒到 24 小时，默认 30 分钟；超时会尝试取消 job 并让维护失败。真实 master 在有迁移任务时会拒绝取消，此时任务保留该 job id 并失败，重试或再次进入恢复会先解决这个 job，不会创建第二个。
- `max_concurrency` 默认 4，范围 1–64。`target_segments` 可选；每次创建 drain job 时，模块会从当前新鲜列表里只保留**不是本次源 segment、仍然存在且状态为 `OK`** 的目标。目标正在排空、已排空或属于待排空节点时会被过滤掉。同一轮里多个节点同时进入排空时共用这套判断，一个节点刚创建的 job 也会立即把它加入排除集合，后处理的节点不会继续用本轮开始时的旧列表把前一个节点选作目标。如果配置了目标却一个都不可用，任务会失败，并在错误里逐个列出不可用目标及其原因（本次源、不存在、状态不是 `OK` 或所属节点正在排空），不会静默改成空列表让 master 任意选择目标。
- `protected_nodes` 写 GPUWorks 节点 UUID。受保护节点不会自动排空，也不会通过节点卸载门禁。若配置里的节点不存在于 GPUWorks，它不会被操作。此外，当 `master_url` 的主机名与某个 GPUWorks 节点的观测地址、主机名或显示名匹配时，该节点也会自动受保护；master 只以独立主机名或 VIP 暴露时应使用 `protected_nodes` 显式列出宿主节点。
- `node_segments` 为节点 UUID 声明静态归属，**静态映射优先于地址匹配**。`segments` 精确匹配 segment 名称；`hosts` 匹配 `te_endpoint` 的主机部分、忽略端口（大小写不敏感，IPv6 会去括号）。一个条目至少要有 `segments` 或 `hosts` 之一。未被静态映射的 segment，再按 `te_endpoint` 主机匹配 GPUWorks 节点观测到的全部控制面地址（含反向连接地址）、主机名和显示名；必须**唯一**匹配一个节点才算归属。
- 客户端不指定端口时，segment 名会带随机端口，重启后精确名称会变化。这时可以配置 `hosts`，或者让 `mooncake_client` 使用固定端口。`hosts` 映射到同一个主机名的多个节点、`segments` 映射冲突、与 `foreign_segments` 重叠，都会使 server 启动配置校验失败。
- 无法匹配、匹配到多个节点、静态映射相互冲突，或静态映射到不存在的节点，都是“归属未知”。归属未知且状态不是 `DRAINED` 的 segment 会显示原因，不会被排空或修改，并会阻止该池中节点的卸载；归属未知但已经是 `DRAINED` 的 segment 已经没有可读缓存，不会阻塞删除。`DRAINED` 是真实 master 给出的状态，每次门禁都会用新鲜列表重新确认。
- `foreign_segments` 显式声明不归 GPUWorks 管理的 segment（例如共享池中的其他客户端）。它们在页面上标为“已声明外部”，不会被操作，也不阻塞节点卸载。只有配置层面的显式声明可以绕过未知归属检查，不提供管理员确认后临时放行。

## 节点生命周期

| GPUWorks 动作 | Mooncake 行为 |
|---|---|
| `cordoned` | 不修改 Mooncake；缓存继续服务现有副本 |
| `draining` | 由下一轮 controller 根据已持久化的调度意图，为有 segment 的池创建维护任务；直接从 `OK` 创建 drain job，由 master 把源 segment 置为 `DRAINING`，成功后任务进入 `drained` |
| `schedulable` | 进入 `restoring`：取消未完成的 drain job，把 `DRAINING` segment 置回 `OK`；出现 `DRAINED` segment 时进入 `awaiting_remount`，等待客户端重新挂载 |
| `POST /nodes/{uuid}/evict` | 只配合 GPUWorks 副本驱逐，不代表 Mooncake 排空完成 |
| 删除节点/卸载 agent | 先执行停止门禁；普通删除和 `force=true` 都执行。`force=true` 默认只跳过 SSH 卸载 agent，不跳过 Mooncake 门禁；仅下面“宕机与强制放行”的条件满足时，管理员可以显式用它放行 |
| 云主机电源关闭 / 释放实例 | 若实例关联了 GPUWorks 节点，先执行相同门禁；未关联节点的云实例不受本模块管理。master 不可达导致拒绝时，管理员可以用 `force=true` 显式放行（见下文） |
| 节点失联或硬故障 | 无法优雅排空；确认宕机且满足条件时，由管理员用 `force=true` 走审计出口，否则需要先恢复可核对的状态 |
| GPUWorks agent 原地升级 | 不在本门禁内：该流程只重启 agent，不停止独立运行的 `mooncake_client` 或主机。若以后升级会停止节点进程，必须改用带门禁的维护流程 |

只对 `draining` 启动维护，不把 `cordoned` 当作退出缓存池的信号。调度 hook 只记录操作人并唤醒 controller，不写维护表、不访问 master、也不等待 controller 的节点操作锁，所以修改调度状态的请求不会被 master 的响应时间拖住。直接删除一个仍有 Mooncake segment 但尚未进入 `draining` 的节点会被拒绝，并返回必须先进入维护的码。

## 状态与失败处理

模块用自己的表保存任务、segment 明细和事件历史，使用独立迁移命名空间 `mooncake`。任务阶段：

- `draining`：期望所有已知 segment 被 drain job 覆盖并最终为 `DRAINED`。controller 不会预先调用 `PUT DRAINING`；它只把 `OK` segment 交给 `CreateDrainJob`，由 master 原子地校验并设置状态。若遇到不在本地 job 跟踪中的 `DRAINING` segment，先尝试恢复为 `OK` 再创建 job；若 master 返回 409（另一个活跃 job 占有它），等待其结束而不是抢占或丢失本地 job id。创建 drain job 时若源或目标在本轮列表之后被占用而返回 409，也保持 `draining`、记录本次冲突并在下一轮重新读取列表后重试，不会把这种状态竞争标为 `failed`。segment 已消失但本地还记着 job id 时，先对账 job：如果 job 已成功，覆盖的 segment 即使已不在列表中也被证明排空；如果 job 失败、丢失或仍在运行，则按 job 结果或等待处理，不会因为“segment 不见了”就直接丢失成功证明。
- `drained`：每个已知 segment 都已被成功 job 覆盖，或 master 明确报告为 `DRAINED`。删除门禁仍会在放行前用同一套归属规则和新鲜列表复核；新映射的 segment、重新变为 `OK`/`DRAINING` 的 segment 会重新打开 `draining`。
- `failed`：master 拒绝请求、job 失败/取消、任务超时、或 segment 进入不可排空的状态。必须由管理员重试；不会自动无限重试失败任务。失败原因会一直保留在任务上，后续成功读取 master 不会清空它；只有重试或改变调度意图重新开始一次尝试时才清除。若失败原因是 job 仍活跃且取消失败（真实 master 在有迁移任务时拒绝取消），任务保留 job id，重试不会创建冲突的新 job，并从重试时刻重新计算 `drain_timeout`。恢复途中重新进入 `draining` 时同样重新计时。
- `restoring`：节点重新可调度后，有活跃 job 时先取消并保留 id；取消被拒绝时留在该阶段、显示错误并继续重试。没有活跃 job 后，把 `DRAINING` 恢复为 `OK`；`DRAINED`、`UNMOUNTING` 等状态不会被直接改回，而是进入 `awaiting_remount`。
- `awaiting_remount`：真实 master 不允许把 `DRAINED` 改回 `OK`。页面提示重启或重新挂载 `mooncake_client`；controller 不再循环调用 `PUT OK`，只等待该节点 segment 重新报告 `OK`（或以新的 `OK` segment 重新挂载）后才删除任务。期间停止门禁保持关闭。

使用 HTTP 元数据服务时，在真实 Mooncake 0.3.14 上强制终止 `mooncake_client` 后立即重启可能报告 `Duplicate rpc_meta key` 并启动失败。应正常停止并重启客户端；如果已经强制终止，等待约 1 分钟后再启动。不要只把单台节点的元数据服务改为 `P2PHANDSHAKE`：该客户端虽能启动且 segment 显示 `OK`，但向仍使用 HTTP 元数据的节点写数据会失败。controller 不操作客户端进程；任务详情里也会提示正常重启和强制终止后的等待时间。

controller 周期性读取 master 并核对实际状态，因此：

- GPUWorks server 重启后，从持久化的任务和 job id 继续。
- Mooncake master 重启后，若段状态回到 `OK`，任务重新进入 `draining` 并再次排空；不会把旧的 job 成功当作永久豁免。已记录的 job 在 master 上不存在时清掉 id，接着按 segment 实际状态继续。
- 维护期间出现新的映射 segment 时，任务重新打开排空，直到新 segment 也被已成功的 job 覆盖。
- drain job 在 master 上消失（例如 master 重启）时，controller 清除失效的 job id 并按 segment 实际状态继续，不会无限查询一个不存在的 job。

`enforce` 模式下，节点删除前的门禁要求每个配置的池都能被核对。任一池存在归属未知且非 `DRAINED` 的 segment 时就拒绝删除；归属未知但已 `DRAINED` 的 segment、以及已声明外部的 segment 不阻塞。master 不可达时同样拒绝（fail closed），节点记录和 SSH 凭据保留。这与“无法证明没有缓存对象时不停止节点”的原则一致。

这条规则是保守的：只要池中还有归属未知且可能持有数据的 segment，该池范围内任何 GPUWorks 节点的卸载都会被拒绝，因为系统无法证明它不属于待删节点。启用 enforcement 前应先查看页面上的未知 segment，配置好静态映射、主机别名或声明外部，否则节点卸载会被阻塞。

## 宕机与强制放行

节点的 agent 和 `mooncake_client` 失联后，segment 可能在客户端 TTL 到期后从 master 列表消失；如果任务还处于失败状态，普通重试无法证明任何东西。为了既能保住数据又能清理真正宕机的节点，提供两条**管理员显式、可审计**的放宽路径。它们都要求调用者是平台管理员、请求带 `force=true`，并由 Mooncake 写入 `force_stop` 事件（节点、操作人、用途、原因、当时可达的池）。

- **节点删除的宕机出口**：节点在 GPUWorks 中处于离线状态（不是仅看 master 列表少了一项）、所有配置的 master 都可达、该节点当前没有仍持有数据的归属 segment（其 segment 已从列表消失，或全部为 `DRAINED`）、且不存在会阻塞的未知归属 segment 时，管理员 `DELETE /nodes/{uuid}?force=true` 可以通过 Mooncake 门禁。普通删除不会放宽；节点在线、任一 master 不可达、仍有 live segment 或存在阻塞未知 segment 时都不放行。在线节点如果只是 `mooncake_client` 停止导致 segment 消失、又没有成功 job 证明，应先恢复或重新挂载客户端再重试，不能仅靠 force 删除在线节点。
- **云主机停止的 master 不可达出口**：`POST /providers/{id}/instances/{externalID}/power?force=true`（仅 `off`）和 `DELETE /providers/{id}/instances/{externalID}?force=true` 在管理员显式要求、Mooncake master 不可达且**所有可达的池都通过了正常检查**时可以放行。归属未知、排空未完成、已有失败任务等可达池上的阻塞不会被这个入口绕过；master 可达时 force 也不会绕过普通门禁。该接口用于避免 master 故障期间云主机持续计费，调用者需明确接受被放宽池中的缓存可能丢失；控制台的关机确认会在管理员遇到该拒绝时提供显式的强制关机确认。
- 两个出口只影响 Mooncake 自己的拒绝；节点删除仍受部署、实例、缓存占用等其他前置条件约束，云主机操作仍受 provider 自身的集群/状态检查约束。

provider 的云主机释放和关机接口在关联 GPUWorks 节点时会先调用停止门禁，并支持上述显式 `force=true`。Kubernetes、Slurm 或其他平台清理在节点已经消失后才发现删除，无法在删除前执行门禁；它们不经过 API 删除处理器，但 controller 每轮都会以当前节点清单核对维护记录，自动删除已不存在节点的陈旧任务，不依赖 API 回调。需要在这些环境里保证删除前排空的部署，应由上层编排先执行 GPUWorks 的 `draining` 流程。已删除节点若留下仍在运行的 `mooncake_client`，它已排空的 segment 会成为无归属但 `DRAINED` 的条目，不阻塞缩容；若客户端重启后把 segment 重新挂载为 `OK`，门禁会再次将其视为可能有数据的未知条目，需要清理客户端或显式声明外部。

## 管理接口

全部需要管理员权限：

- `GET /api/v1/x/mooncake/status`：池的最近一次可达状态、受保护节点、当前任务和 segment。可带 `?node=<node-uuid>` 只看一个节点（响应同时带 `node_protected`）。
- `GET /api/v1/x/mooncake/events?node=<node-uuid>`：最近 100 条维护事件。
- `POST /api/v1/x/mooncake/nodes/{uuid}/retry`：把该节点处于 `failed` 的任务重新置为 `draining` 并唤醒 controller；没有失败任务时返回 409 `MOONCAKE_NO_FAILED_TASK`。

删除/卸载或云主机停止被门禁拒绝时返回 409，码为 `MOONCAKE_NODE_PROTECTED`、`MOONCAKE_DRAIN_REQUIRED`、`MOONCAKE_DRAIN_PENDING`、`MOONCAKE_DRAIN_FAILED`、`MOONCAKE_MASTER_UNAVAILABLE` 或 `MOONCAKE_SEGMENT_OWNERSHIP_UNKNOWN` 之一。码和参数按 API 错误约定给出，控制台提供中英文文案。节点删除已有的 `force` 查询参数和 provider 的 `force=true` 仍走同一套 API 鉴权；只有平台管理员能触发上述放宽，force 本身不会跳过其他门禁或前置条件。

状态接口还返回池容量与节点本地 segment 视图：controller 按 `reconcile_interval` 为每个池读取一次 `/get_segments_detail`，同一份列表复用于库存、该池所有维护任务和门禁复核。`capacity_bytes` 是各 segment `size_bytes` 的注册总容量，排空或 `DRAINED` 不会让它变小；`allocatable_bytes` 和 `used_bytes` 来自 allocator，只有 `OK` segment 才有可分配容量。真实 master 会在 segment 离开 `OK` 时移除 allocator，因此界面同时显示“可分配容量”和“注册容量”，不把 allocator 缺失当作注册容量为 0。

页面按统一归属规则把 segment 分为已归属节点、已声明外部和归属未知三类，并按节点聚合本地容量。归属未知且非 `DRAINED` 的 segment 显示原因且会阻止卸载；归属未知但已 `DRAINED` 的条目标为“已排空、无归属”，只读且不阻塞；已声明外部只读展示。某个池不可达时，保留该池上一次成功的数据并标记为陈旧；其他池继续更新，不会因为一个池成功而丢掉失败池的容量。`?node=` 把节点容量视图过滤到指定节点。

页面在“管理”菜单下提供独立的 **Mooncake** 页（仅管理员可见），显示概览、池健康、池容量与使用率、节点本地 segment 容量、维护任务、drain job 进度、segment 和事件历史；失败任务可在页面上重试，`awaiting_remount` 任务显示客户端重新挂载提示。节点详情的基础页签也有 Mooncake 卡片，显示该节点的本地容量和维护状态并链接到过滤后的页面。

## 测试

- 常规单元测试使用遵循真实 0.3.14 状态规则的 fake master：只接受 `OK` 源创建 drain job、由 master 自己置 `DRAINING`、成功置 `DRAINED`、失败/取消恢复源 segment、活跃迁移时拒绝取消、非 `OK` segment 的 allocator 容量为 0。`go test ./internal/server/mooncake` 覆盖排空、恢复、超时取消与重试计时、segment 消失后的 job 对账、失败原因保留、`target_segments` 过滤、同一轮多节点排空时排除待排空目标、创建 job 的 409 重试、主机别名归属、未知归属与 `DRAINED` 例外、宕机 force 出口、云主机 master 不可达 force 出口、陈旧库存和错误清理。
- 可选的真实 contract test 为 `TestRealMooncakeDrainGateAndRemount`，默认跳过。只有设置 `GPUWORKS_REAL_MOONCAKE_URL` 和 `GPUWORKS_REAL_MOONCAKE_REMOUNT_CMD` 后才在隔离的真实 master/client 上运行，覆盖源/目标重叠时的过滤、排空、删除门禁、`awaiting_remount` 和客户端重新挂载后的恢复。它只能连接临时隔离的测试 master，不得指向生产环境。

## 边界

- 不启停、不卸载节点上的 `mooncake_client`。`awaiting_remount` 只提示并等待客户端重新挂载，不会替操作者重启进程。主机上手工停止客户端或重启主机无法被控制面拦截；必须走 GPUWorks 的维护入口，并在停止前确认节点已排空。
- 不移动或高可用化 Mooncake master，也不操作 master 所在的受保护节点。
- 只操作归属 GPUWorks 节点的源 segment。目标 segment 由 master 选择，或用 `target_segments` 限定；配置的目标在每次请求时按新鲜状态过滤。
- 这是单 GPUWorks server 可用的模块；控制面集群的 leader 切换会从持久表恢复，但本阶段的部署目标保持单管理节点。
- 节点删除门禁只负责“停止/卸载之前”的顺序。节点必须已经满足 GPUWorks 原有的无部署、无实例等删除条件。
