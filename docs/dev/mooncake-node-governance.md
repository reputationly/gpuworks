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
        target_segments: []       # 留空由 master 选择目标 segment
        protected_nodes:
          - 00000000-0000-0000-0000-000000000001
        node_segments:            # 无法按 te_endpoint 自动匹配时的静态兜底
          - node: 00000000-0000-0000-0000-000000000002
            segments:
              - segment-a
```

- `master_url` 只接受不带凭据、查询参数和 fragment 的 `http`/`https` 地址。Mooncake 0.3.14 的控制接口本身不认证，应只让 GPUWorks server 从受控网络访问 master。
- `mode` 缺省或为空是 `off`：不注册 API、不挂菜单、不运行控制循环，节点行为与没有模块时一致。`enforce` 至少需要一个池。
- `reconcile_interval` 为 1 秒到 5 分钟，默认 10 秒。`timeout` 为 500 毫秒到 2 分钟，默认 5 秒。`drain_timeout` 为 1 秒到 24 小时，默认 30 分钟；超时会取消任务并让维护失败，等待管理员重试。
- `max_concurrency` 默认 4，范围 1–64。`target_segments` 可选，不在配置中硬编码 master 数量。
- `protected_nodes` 写 GPUWorks 节点 UUID。受保护节点不会自动排空，也不会通过节点卸载门禁。若配置里的节点不存在于 GPUWorks，它不会被操作。此外，当 `master_url` 的主机名与某个 GPUWorks 节点的观测地址、主机名或显示名匹配时，该节点也会自动受保护；master 只以独立主机名或 VIP 暴露时应使用 `protected_nodes` 显式列出宿主节点。
- `node_segments` 把节点 UUID 静态映射到 segment 名称；自动发现与静态映射取并集。自动发现按 `te_endpoint` 的主机部分匹配 GPUWorks 节点的观测地址、主机名和显示名；无法唯一确认归属时使用静态映射，不要猜测其他 master 上的 segment。

## 节点生命周期

| GPUWorks 动作 | Mooncake 行为 |
|---|---|
| `cordoned` | 不修改 Mooncake；缓存继续服务现有副本 |
| `draining` | 为每个启用的池持久化维护任务，将节点 segment 置为 `DRAINING`，创建并跟踪 drain job，成功后任务进入 `drained` |
| `schedulable` | 进入 `restoring`：取消未完成的 drain job，将 segment 置回 `OK`，全部确认后删除任务 |
| `POST /nodes/{uuid}/evict` | 只配合 GPUWorks 副本驱逐，不代表 Mooncake 排空完成 |
| 删除节点/卸载 agent | 先执行停止门禁；普通删除和 `force=true` 都执行。`force=true` 只跳过 SSH 卸载 agent，不跳过 Mooncake 门禁 |
| 节点失联或硬故障 | 无法优雅排空；门禁不会放行，需要先恢复可核对的状态 |
| GPUWorks agent 原地升级 | 不在本门禁内：该流程只重启 agent，不停止独立运行的 `mooncake_client` 或主机。若以后升级会停止节点进程，必须改用带门禁的维护流程 |

只对 `draining` 启动维护，不把 `cordoned` 当作退出缓存池的信号。直接删除一个仍有 Mooncake segment 但尚未进入 `draining` 的节点会被拒绝，并返回必须先进入维护的码。

## 状态与失败处理

模块用自己的表保存任务、segment 明细和事件历史，使用独立迁移命名空间 `mooncake`。任务阶段：

- `draining`：期望所有已知 segment 为 `DRAINING`；未被已成功 job 覆盖的 segment 会创建新的 drain job。
- `drained`：每个已知 segment 都已被状态为 `SUCCEEDED` 的 job 覆盖，或 master 明确报告为 `DRAINED`。删除门禁仍会在放行前重新检查 master 状态。
- `failed`：master 拒绝请求、job 失败/取消、任务超时、或 segment 进入不可排空的状态。必须由管理员重试；不会自动无限重试失败任务。
- `restoring`：节点重新可调度后，恢复 segment 到 `OK`；有活跃 job 时先取消。master 或 segment 尚不可用时保持该阶段并重试，停止门禁保持关闭。

controller 周期性读取 master 并核对实际状态，因此：

- GPUWorks server 重启后，从持久化的任务和 job id 继续。
- Mooncake master 重启后，若段状态回到 `OK`，任务重新进入 `draining` 并再次排空；不会把旧的 job 成功当作永久豁免。
- 维护期间出现新的映射 segment 时，任务重新打开排空，直到新 segment 也被已成功的 job 覆盖。
- drain job 在 master 上消失（例如 master 重启）时，未完成任务进入失败，管理员需要重试。

`enforce` 模式下，节点删除前的门禁要求每个配置的池都能被核对。master 不可达时门禁默认拒绝删除（fail closed），节点记录和 SSH 凭据保留。这与“无法证明没有缓存对象时不停止节点”的原则一致。

## 管理接口

全部需要管理员权限：

- `GET /api/v1/x/mooncake/status`：池的最近一次可达状态、受保护节点、当前任务和 segment。可带 `?node=<node-uuid>` 只看一个节点（响应同时带 `node_protected`）。
- `GET /api/v1/x/mooncake/events?node=<node-uuid>`：最近 100 条维护事件。
- `POST /api/v1/x/mooncake/nodes/{uuid}/retry`：把该节点处于 `failed` 的任务重新置为 `draining` 并唤醒 controller；没有失败任务时返回 409 `MOONCAKE_NO_FAILED_TASK`。

删除/卸载被门禁拒绝时返回 409，码为 `MOONCAKE_NODE_PROTECTED`、`MOONCAKE_DRAIN_REQUIRED`、`MOONCAKE_DRAIN_PENDING`、`MOONCAKE_DRAIN_FAILED` 或 `MOONCAKE_MASTER_UNAVAILABLE` 之一。码和参数按 API 错误约定给出，控制台提供中英文文案。

状态接口还返回池容量与节点本地 segment 视图：controller 按 `reconcile_interval` 读取每个池的 `/get_segments_detail`，把各 segment 的 allocator 容量和已用量汇总为池总量，并按节点聚合成本地容量。segment 归属优先用池配置的 `node_segments` 静态映射，否则只在 `te_endpoint` 主机与某个 GPUWorks 节点的观测地址、主机名或显示名**唯一**匹配时归属；匹配不到或匹配到多个节点的 segment 标为未纳管，仅只读展示，门禁不会操作它们。`?node=` 同时把该视图过滤到指定节点。

页面在“管理”菜单下提供独立的 **Mooncake** 页（仅管理员可见），显示概览、池健康、池容量与使用率、节点本地 segment 容量、维护任务、drain job 进度、segment 和事件历史；失败任务可在页面上重试。节点详情的基础页签也有 Mooncake 卡片，显示该节点的本地容量和维护状态并链接到过滤后的页面。

## 边界

- 不启停、不卸载节点上的 `mooncake_client`。主机上手工停止客户端或重启主机无法被控制面拦截；必须走 GPUWorks 的维护入口，并在停止前确认节点已排空。
- 不移动或高可用化 Mooncake master，也不操作 master 所在的受保护节点。
- 只操作归属 GPUWorks 节点的源 segment。目标 segment 由 master 选择，或用 `target_segments` 限定。
- 这是单 GPUWorks server 可用的模块；控制面集群的 leader 切换会从持久表恢复，但本阶段的部署目标保持单管理节点。
- 节点删除门禁只负责“停止/卸载之前”的顺序。节点必须已经满足 GPUWorks 原有的无部署、无实例等删除条件。
