import { useMemo, useState } from "react";
import { useTranslation } from "react-i18next";
import { useSearchParams } from "react-router-dom";
import { mooncakeApi, usePolling, type MooncakePool, type MooncakeTask } from "../../api";
import { apiErrorText } from "../../apiError";
import { Badge, type BadgeStatus } from "../../components/ui/badge";
import { Button } from "../../components/ui/button";
import { MetricCard } from "../../components/ui/metric-card";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../../components/ui/table";
import PageHeader from "../../components/PageHeader";
import { formatTime } from "../../i18n/datetime";
import { message } from "../../ui-kit/feedback";
import { Notice } from "../../ui-kit/Notice";
import { Spinner } from "../../ui-kit/Spinner";
import TaskDetail from "./TaskDetail";
import { MooncakeCapacity, MooncakeJobProgress, MooncakePhaseTag } from "./shared";

const POLL_MS = 5_000;

const taskKey = (task: MooncakeTask) => `${task.node_uuid}|${task.pool}`;

function poolHealth(pool: MooncakePool): { status: BadgeStatus; label: string } {
  if (!pool.checked) return { status: "neutral", label: "pools.unchecked" };
  return pool.reachable
    ? { status: "success", label: "pools.reachable" }
    : { status: "danger", label: "pools.unreachable" };
}

export default function MooncakePage() {
  const { t } = useTranslation("mooncake");
  const { t: tCommon } = useTranslation("common");
  const [params, setParams] = useSearchParams();
  const nodeParam = params.get("node") ?? "";
  const status = usePolling(() => mooncakeApi.status(nodeParam || undefined), POLL_MS, [nodeParam]);
  const [selectedKey, setSelectedKey] = useState<string | null>(null);
  const [retryingKey, setRetryingKey] = useState<string | null>(null);
  const data = status.data;
  const tasks = data?.tasks ?? [];
  const inventory = data?.inventory ?? [];
  const counts = useMemo(() => ({
    total: tasks.length,
    draining: tasks.filter((task) => task.phase === "draining").length,
    drained: tasks.filter((task) => task.phase === "drained").length,
    failed: tasks.filter((task) => task.phase === "failed").length,
    restoring: tasks.filter((task) => task.phase === "restoring" || task.phase === "awaiting_remount").length,
  }), [tasks]);
  const selected = tasks.find((task) => taskKey(task) === selectedKey);

  const clearNode = () => {
    const next = new URLSearchParams(params);
    next.delete("node");
    setParams(next);
  };

  const retryTask = async (task: MooncakeTask) => {
    const key = taskKey(task);
    setRetryingKey(key);
    try {
      await mooncakeApi.retry(task.node_uuid);
      message.success(t("tasks.retrySuccess"));
      await status.refetch();
    } catch (e) {
      message.error(t("tasks.retryFailed", { detail: apiErrorText(tCommon, e) }));
    } finally {
      setRetryingKey(null);
    }
  };

  const header = (
    <PageHeader
      title={t("page.title")}
      description={t("page.description")}
      extra={
        <div className="flex flex-wrap items-center gap-2">
          {nodeParam && (
            <Button variant="tertiary" onClick={clearNode}>{t("page.allNodes")}</Button>
          )}
          <Button variant="secondary" loading={status.loading} onClick={() => void status.refetch()}>
            {t("page.refresh")}
          </Button>
        </div>
      }
    />
  );

  if (!data && status.loading) {
    return (
      <>
        {header}
        <div className="mooncake-loading"><Spinner label={t("page.loading")} /></div>
      </>
    );
  }
  if (!data) {
    return (
      <>
        {header}
        <Notice
          tone="danger"
          title={t("page.loadFailed", { detail: status.error?.message ?? t("tasks.unknown") })}
          action={<Button size="sm" variant="secondary" onClick={() => void status.refetch()}>{t("page.refresh")}</Button>}
        />
      </>
    );
  }

  return (
    <>
      {header}
      <div className="mooncake-page">
        {status.error && (
          <Notice
            tone="warning"
            title={t("page.refreshFailed", { detail: status.error.message })}
            action={<Button size="sm" variant="secondary" onClick={() => void status.refetch()}>{t("page.refresh")}</Button>}
          />
        )}
        {nodeParam && <Notice tone="info" title={t("page.filteredNode", { node: nodeParam })} />}
        {data.node_protected && <Notice tone="warning" title={t("page.protected")} />}
        <div className="grid grid-cols-2 gap-3 md:grid-cols-5">
          <MetricCard className="rounded-xl border border-border bg-surface-floating p-4" label={t("summary.total")} value={counts.total} />
          <MetricCard className="rounded-xl border border-border bg-surface-floating p-4" label={t("summary.draining")} value={counts.draining} />
          <MetricCard className="rounded-xl border border-border bg-surface-floating p-4" label={t("summary.drained")} value={counts.drained} />
          <MetricCard className="rounded-xl border border-border bg-surface-floating p-4" label={t("summary.failed")} value={counts.failed} />
          <MetricCard className="rounded-xl border border-border bg-surface-floating p-4" label={t("summary.restoring")} value={counts.restoring} />
        </div>

        <section className="rounded-xl border border-border bg-surface-floating p-4">
          <h2 className="mooncake-section-title">{t("pools.title")}</h2>
          {data.pools.length === 0 ? (
            <p className="mooncake-muted">{t("pools.empty")}</p>
          ) : (
            <Table variant="bordered" size="sm" containerClassName="overflow-x-auto">
              <TableHeader>
                <TableRow>
                  <TableHead>{t("pools.name")}</TableHead>
                  <TableHead>{t("pools.master")}</TableHead>
                  <TableHead>{t("pools.protected")}</TableHead>
                  <TableHead>{t("pools.segments")}</TableHead>
                  <TableHead>{t("pools.usage")}</TableHead>
                  <TableHead>{t("pools.lastChecked")}</TableHead>
                  <TableHead>{t("pools.lastError")}</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {data.pools.map((pool) => {
                  const health = poolHealth(pool);
                  return (
                    <TableRow key={pool.name}>
                      <TableCell>{pool.name}</TableCell>
                      <TableCell><Badge size="sm" status={health.status}>{t(health.label)}</Badge></TableCell>
                      <TableCell>{t("pools.count", { count: pool.protected_nodes.length })}</TableCell>
                      <TableCell>
                        <div>{pool.segment_count}</div>
                        {pool.unmapped_segments > 0 && (
                          <div className="mooncake-warning-text">{t("pools.unmapped", { count: pool.unmapped_segments })}</div>
                        )}
                        {pool.external_segments > 0 && (
                          <div className="mooncake-muted">{t("pools.external", { count: pool.external_segments })}</div>
                        )}
                        {pool.drained_unknown_segments > 0 && (
                          <div className="mooncake-muted">{t("pools.drainedUnknown", { count: pool.drained_unknown_segments })}</div>
                        )}
                      </TableCell>
                      <TableCell>
                        {pool.capacity_bytes > 0 ? (
                          <MooncakeCapacity
                            used={pool.used_bytes}
                            capacity={pool.capacity_bytes}
                            allocatable={pool.allocatable_bytes}
                            label={t("pools.usage")}
                          />
                        ) : "—"}
                        {pool.inventory_stale && (
                          <div className="mooncake-muted">{t("pools.stale")}</div>
                        )}
                      </TableCell>
                      <TableCell>{pool.checked ? formatTime(pool.last_checked_at) : t("pools.unchecked")}</TableCell>
                      <TableCell>
                        {pool.last_error ? (
                          <span className="mooncake-error-cell" title={pool.last_error}>{pool.last_error}</span>
                        ) : "—"}
                      </TableCell>
                    </TableRow>
                  );
                })}
              </TableBody>
            </Table>
          )}
        </section>

        <section className="rounded-xl border border-border bg-surface-floating p-4">
          <div className="mooncake-section-head">
            <div>
              <h2 className="mooncake-section-title">{t("inventory.title")}</h2>
              <p className="mooncake-muted mooncake-section-description">{t("inventory.description")}</p>
            </div>
            {data.inventory_refreshed_at && (
              <span className="mooncake-muted">{t("inventory.refreshedAt", { time: formatTime(data.inventory_refreshed_at) })}</span>
            )}
          </div>
          {inventory.length === 0 ? (
            <p className="mooncake-muted">{t("inventory.empty")}</p>
          ) : (
            <Table variant="bordered" size="sm" containerClassName="overflow-x-auto">
              <TableHeader>
                <TableRow>
                  <TableHead>{t("inventory.node")}</TableHead>
                  <TableHead>{t("inventory.pool")}</TableHead>
                  <TableHead>{t("inventory.segments")}</TableHead>
                  <TableHead>{t("inventory.usage")}</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {inventory.map((group) => (
                  <TableRow key={`${group.pool}|${group.kind}|${group.managed ? group.node_uuid : group.label}`}>
                    <TableCell>
                      <div className="flex flex-wrap items-center gap-2">
                        <div>
                          <div>{group.managed ? group.node_name || group.node_uuid : group.label}</div>
                          {group.managed && <div className="mooncake-muted mooncake-mono">{group.node_uuid}</div>}
                          {group.reason && <div className="mooncake-muted">{group.reason}</div>}
                        </div>
                        {group.kind === "external" && <Badge size="sm" status="neutral">{t("inventory.external")}</Badge>}
                        {group.kind === "unknown" && (
                          <Badge size="sm" status={group.blocking ? "warning" : "neutral"}>
                            {t(group.blocking ? "inventory.unknown" : "inventory.drainedUnknown")}
                          </Badge>
                        )}
                        {group.protected && <Badge size="sm" status="warning">{t("inventory.protected")}</Badge>}
                      </div>
                    </TableCell>
                    <TableCell><Badge color="gray" size="sm">{group.pool}</Badge></TableCell>
                    <TableCell>
                      <div>{t("inventory.segmentCount", { count: group.segment_count })}</div>
                      {group.segment_count > 0 && (
                        <div className="mooncake-muted mooncake-segment-names" title={group.segments.map((segment) => segment.name).join(", ")}>
                          {group.segments.map((segment) => segment.name).join(", ")}
                        </div>
                      )}
                    </TableCell>
                    <TableCell>
                      <MooncakeCapacity
                        used={group.used_bytes}
                        capacity={group.capacity_bytes}
                        allocatable={group.allocatable_bytes}
                        label={t("inventory.usage")}
                      />
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          )}
        </section>

        <section className="rounded-xl border border-border bg-surface-floating p-4">
          <h2 className="mooncake-section-title">{t("tasks.title")}</h2>
          {tasks.length === 0 ? (
            <p className="mooncake-muted">{t("tasks.empty")}</p>
          ) : (
            <Table variant="bordered" size="sm" containerClassName="overflow-x-auto">
              <TableHeader>
                <TableRow>
                  <TableHead>{t("tasks.node")}</TableHead>
                  <TableHead>{t("tasks.pool")}</TableHead>
                  <TableHead>{t("tasks.phase")}</TableHead>
                  <TableHead>{t("tasks.segments")}</TableHead>
                  <TableHead>{t("tasks.job")}</TableHead>
                  <TableHead>{t("tasks.error")}</TableHead>
                  <TableHead>{t("tasks.updated")}</TableHead>
                  <TableHead>{t("tasks.actions")}</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {tasks.map((task) => (
                  <TableRow key={taskKey(task)}>
                    <TableCell>
                      <div>{task.node_name || task.node_uuid}</div>
                      <div className="mooncake-muted mooncake-mono">{task.node_uuid}</div>
                    </TableCell>
                    <TableCell><Badge color="gray" size="sm">{task.pool}</Badge></TableCell>
                    <TableCell><MooncakePhaseTag phase={task.phase} /></TableCell>
                    <TableCell>
                      {task.segments.length === 0
                        ? "—"
                        : t("tasks.segmentSummary", {
                            drained: task.segments.filter((segment) => segment.drained).length,
                            total: task.segments.length,
                          })}
                    </TableCell>
                    <TableCell><MooncakeJobProgress task={task} /></TableCell>
                    <TableCell>
                      {task.last_error ? (
                        <span className="mooncake-error-cell" title={task.last_error}>{task.last_error}</span>
                      ) : "—"}
                    </TableCell>
                    <TableCell>{formatTime(task.updated_at)}</TableCell>
                    <TableCell>
                      <div className="flex flex-wrap items-center gap-1">
                        <Button size="xs" variant="secondary" onClick={() => setSelectedKey(taskKey(task))}>
                          {t("tasks.details")}
                        </Button>
                        {task.phase === "failed" && (
                          <Button
                            size="xs"
                            variant="destructive"
                            loading={retryingKey === taskKey(task)}
                            onClick={() => void retryTask(task)}
                          >
                            {t("tasks.retry")}
                          </Button>
                        )}
                      </div>
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          )}
        </section>
      </div>
      {selected && (
        <TaskDetail
          key={taskKey(selected)}
          task={selected}
          retrying={retryingKey === taskKey(selected)}
          onClose={() => setSelectedKey(null)}
          onRetry={(task) => void retryTask(task)}
        />
      )}
    </>
  );
}
