import { useTranslation } from "react-i18next";
import type { MooncakeEvent, MooncakeTask } from "../../api";
import { mooncakeApi, usePolling } from "../../api";
import { Badge } from "../../components/ui/badge";
import { Button } from "../../components/ui/button";
import { DetailList, DetailListItem, DetailListLabel, DetailListValue } from "../../components/ui/detail-list";
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "../../components/ui/table";
import { formatBytes } from "../../format";
import { formatTime } from "../../i18n/datetime";
import { HelpTip } from "../../ui-kit/HelpTip";
import { Notice } from "../../ui-kit/Notice";
import { SideDrawer } from "../../ui-kit/SideDrawer";
import { Spinner } from "../../ui-kit/Spinner";
import { MooncakeJobProgress, MooncakePhaseTag, MooncakeSegmentStatusTag } from "./shared";

export default function TaskDetail({
  task,
  retrying,
  onClose,
  onRetry,
}: {
  task: MooncakeTask;
  retrying: boolean;
  onClose: () => void;
  onRetry: (task: MooncakeTask) => void;
}) {
  const { t } = useTranslation("mooncake");
  return (
    <SideDrawer
      open
      onClose={onClose}
      width={820}
      title={t("detail.title")}
      extra={
        task.phase === "failed" ? (
          <Button variant="destructive" loading={retrying} onClick={() => onRetry(task)}>
            {t("tasks.retry")}
          </Button>
        ) : undefined
      }
    >
      <div className="flex flex-col gap-4">
        {task.last_error && (
          <Notice tone="danger" title={t("detail.lastError")}>{task.last_error}</Notice>
        )}
        {task.phase === "awaiting_remount" && (
          <Notice tone="info" title={t("detail.awaitingRemountTitle")}>
            {t("detail.awaitingRemountWarning")}
            <HelpTip content={t("detail.awaitingRemountHelp")} />
          </Notice>
        )}
        <DetailList>
          <DetailListItem>
            <DetailListLabel>{t("detail.node")}</DetailListLabel>
            <DetailListValue>{task.node_name || task.node_uuid} ({task.node_uuid})</DetailListValue>
          </DetailListItem>
          <DetailListItem>
            <DetailListLabel>{t("detail.pool")}</DetailListLabel>
            <DetailListValue>{task.pool}</DetailListValue>
          </DetailListItem>
          <DetailListItem>
            <DetailListLabel>{t("detail.phase")}</DetailListLabel>
            <DetailListValue><MooncakePhaseTag phase={task.phase} /></DetailListValue>
          </DetailListItem>
          <DetailListItem>
            <DetailListLabel>{t("detail.started")}</DetailListLabel>
            <DetailListValue>{formatTime(task.created_at)}</DetailListValue>
          </DetailListItem>
          <DetailListItem>
            <DetailListLabel>{t("detail.updated")}</DetailListLabel>
            <DetailListValue>{formatTime(task.updated_at)}</DetailListValue>
          </DetailListItem>
          <DetailListItem>
            <DetailListLabel>{t("detail.actor")}</DetailListLabel>
            <DetailListValue>{task.actor || t("detail.noActor")}</DetailListValue>
          </DetailListItem>
          <DetailListItem>
            <DetailListLabel>{t("detail.currentJob")}</DetailListLabel>
            <DetailListValue>{task.job_id || "—"}</DetailListValue>
          </DetailListItem>
          <DetailListItem>
            <DetailListLabel>{t("detail.lastJob")}</DetailListLabel>
            <DetailListValue>{task.last_job_id || "—"}</DetailListValue>
          </DetailListItem>
          <DetailListItem>
            <DetailListLabel>{t("tasks.progress")}</DetailListLabel>
            <DetailListValue><MooncakeJobProgress task={task} /></DetailListValue>
          </DetailListItem>
          {task.job_message && (
            <DetailListItem>
              <DetailListLabel>{t("detail.jobMessage")}</DetailListLabel>
              <DetailListValue>{task.job_message}</DetailListValue>
            </DetailListItem>
          )}
        </DetailList>
        <section>
          <h3 className="mooncake-section-title">{t("detail.segments")}</h3>
          {task.segments.length === 0 ? (
            <p className="mooncake-muted">{t("detail.noSegments")}</p>
          ) : (
            <Table variant="bordered" size="sm" containerClassName="overflow-x-auto">
              <TableHeader>
                <TableRow>
                  <TableHead>{t("detail.segmentName")}</TableHead>
                  <TableHead>{t("detail.segmentStatus")}</TableHead>
                  <TableHead>{t("detail.drained")}</TableHead>
                  <TableHead>{t("detail.capacity")}</TableHead>
                  <TableHead>{t("detail.segmentJob")}</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {task.segments.map((segment) => (
                  <TableRow key={segment.name}>
                    <TableCell>{segment.name}</TableCell>
                    <TableCell><MooncakeSegmentStatusTag status={segment.observed_status} /></TableCell>
                    <TableCell>
                      <Badge size="sm" status={segment.drained ? "success" : "warning"}>
                        {t(segment.drained ? "detail.drainedYes" : "detail.drainedNo")}
                      </Badge>
                    </TableCell>
                    <TableCell>{formatBytes(segment.used_bytes)} / {formatBytes(segment.capacity_bytes)}</TableCell>
                    <TableCell><span className="mooncake-muted">{segment.job_id || "—"}</span></TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          )}
        </section>
        <TaskEvents nodeUUID={task.node_uuid} />
      </div>
    </SideDrawer>
  );
}

function TaskEvents({ nodeUUID }: { nodeUUID: string }) {
  const { t } = useTranslation("mooncake");
  const events = usePolling(() => mooncakeApi.events(nodeUUID), 10_000, [nodeUUID]);
  const rows = events.data?.events ?? [];
  return (
    <section>
      <h3 className="mooncake-section-title">{t("detail.events")}</h3>
      <div className="flex flex-col gap-3">
        {events.error && (
          <Notice tone="warning" title={t("detail.eventsFailed", { detail: events.error.message })} />
        )}
        {!events.data && events.loading ? (
          <Spinner label={t("page.loading")} />
        ) : rows.length === 0 ? (
          <p className="mooncake-muted">{t("detail.eventsEmpty")}</p>
        ) : (
          <Table variant="bordered" size="sm" containerClassName="overflow-x-auto">
            <TableHeader>
              <TableRow>
                <TableHead>{t("detail.eventTime")}</TableHead>
                <TableHead>{t("detail.eventAction")}</TableHead>
                <TableHead>{t("detail.eventPhase")}</TableHead>
                <TableHead>{t("detail.eventJob")}</TableHead>
                <TableHead>{t("detail.eventActor")}</TableHead>
                <TableHead>{t("detail.eventDetail")}</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {rows.map((event: MooncakeEvent) => (
                <TableRow key={event.id}>
                  <TableCell>{formatTime(event.created_at)}</TableCell>
                  <TableCell>{t(`eventAction.${event.action}`, { defaultValue: event.action })}</TableCell>
                  <TableCell>{t(`phase.${event.phase}`, { defaultValue: event.phase || "—" })}</TableCell>
                  <TableCell><span className="mooncake-muted">{event.job_id || "—"}</span></TableCell>
                  <TableCell>{event.actor || t("detail.noActor")}</TableCell>
                  <TableCell>{event.detail || "—"}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        )}
      </div>
    </section>
  );
}
