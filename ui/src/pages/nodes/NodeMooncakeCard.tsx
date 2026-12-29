import { useState } from "react";
import { useTranslation } from "react-i18next";
import { Link } from "react-router-dom";
import { mooncakeApi, usePolling, type MooncakeTask } from "../../api";
import { apiErrorText } from "../../apiError";
import { Badge } from "../../components/ui/badge";
import { Button } from "../../components/ui/button";
import DetailSection from "../../components/detail/DetailSection";
import { message } from "../../ui-kit/feedback";
import { MooncakeCapacity, MooncakeJobProgress, MooncakePhaseTag } from "../mooncake/shared";

const POLL_MS = 10_000;

const taskKey = (task: MooncakeTask) => `${task.node_uuid}|${task.pool}`;

// NodeMooncakeCard is the node detail's view of the Mooncake maintenance
// state. It renders nothing when the server has no Mooncake module enabled
// (404) or for a viewer who may not read it (403); those are normal answers
// for a community server or a non-administrator.
export default function NodeMooncakeCard({ nodeUUID }: { nodeUUID: string }) {
  const { t } = useTranslation("mooncake");
  const { t: tCommon } = useTranslation("common");
  const status = usePolling(() => mooncakeApi.status(nodeUUID), POLL_MS, [nodeUUID]);
  const [retryingKey, setRetryingKey] = useState<string | null>(null);
  const data = status.data;
  if (!data) return null;
  const tasks = data.tasks;
  const groups = data.inventory ?? [];
  const protectedNode = Boolean(data.node_protected) || groups.some((group) => group.protected);

  const retry = async (task: MooncakeTask) => {
    const key = taskKey(task);
    setRetryingKey(key);
    try {
      await mooncakeApi.retry(task.node_uuid);
      message.success(t("nodeCard.retrySuccess"));
      await status.refetch();
    } catch (e) {
      message.error(t("nodeCard.retryFailed", { detail: apiErrorText(tCommon, e) }));
    } finally {
      setRetryingKey(null);
    }
  };

  return (
    <DetailSection title={t("nodeCard.title")}>
      <div className="flex flex-col gap-3">
        {protectedNode && (
          <div className="flex flex-wrap items-center gap-2">
            <Badge status="warning" size="sm">{t("nodeCard.protectedTag")}</Badge>
            <span>{t("nodeCard.protected")}</span>
          </div>
        )}
        {groups.length > 0 && (
          <div className="flex flex-col gap-2">
            <div className="mooncake-muted">{t("nodeCard.capacityTitle")}</div>
            {groups.map((group) => (
              <div key={group.pool} className="flex flex-col gap-1">
                <div className="flex flex-wrap items-center gap-2">
                  <Badge color="gray" size="sm">{group.pool}</Badge>
                  <span>{t("inventory.segmentCount", { count: group.segment_count })}</span>
                  {group.protected && <Badge status="warning" size="sm">{t("nodeCard.protectedTag")}</Badge>}
                </div>
                <MooncakeCapacity
                  used={group.used_bytes}
                  capacity={group.capacity_bytes}
                  allocatable={group.allocatable_bytes}
                  label={t("inventory.usage")}
                />
                {group.segment_count > 0 && (
                  <div
                    className="mooncake-muted mooncake-segment-names"
                    title={group.segments.map((segment) => segment.name).join(", ")}
                  >
                    {group.segments.map((segment) => segment.name).join(", ")}
                  </div>
                )}
              </div>
            ))}
          </div>
        )}
        {tasks.length === 0 ? (
          <div className="mooncake-muted">{t("nodeCard.noTask")}</div>
        ) : (
          tasks.map((task) => (
            <div key={taskKey(task)} className="flex flex-col gap-1">
              <div className="flex flex-wrap items-center gap-2">
                <Badge color="gray" size="sm">{task.pool}</Badge>
                <MooncakePhaseTag phase={task.phase} />
                {task.segments.length > 0 && (
                  <span className="mooncake-muted">
                    {t("tasks.segmentSummary", {
                      drained: task.segments.filter((segment) => segment.drained).length,
                      total: task.segments.length,
                    })}
                  </span>
                )}
                {task.phase === "failed" && (
                  <Button
                    size="xs"
                    variant="destructive"
                    loading={retryingKey === taskKey(task)}
                    onClick={() => void retry(task)}
                  >
                    {t("nodeCard.retry")}
                  </Button>
                )}
              </div>
              {task.job_state && (
                <div>
                  <MooncakeJobProgress task={task} compact />
                </div>
              )}
              {task.phase === "awaiting_remount" && (
                <div className="mooncake-muted">{t("nodeCard.awaitingRemount")}</div>
              )}
              {task.last_error && (
                <div className="mooncake-muted mooncake-error-cell" title={task.last_error}>
                  {t("nodeCard.lastError")}: {task.last_error}
                </div>
              )}
            </div>
          ))
        )}
        <Link className="text-fg-brand underline underline-offset-2" to={`/mooncake?node=${encodeURIComponent(nodeUUID)}`}>
          {t("nodeCard.open")}
        </Link>
      </div>
    </DetailSection>
  );
}
