import { Badge, type BadgeStatus } from "../../components/ui/badge";
import { Progress } from "../../ui-kit/Progress";
import { useTranslation } from "react-i18next";
import type { MooncakePhase, MooncakeTask } from "../../api";
import { formatBytes } from "../../format";

const PHASE_STATUS: Record<MooncakePhase, BadgeStatus> = {
  draining: "info",
  drained: "success",
  failed: "danger",
  restoring: "warning",
  awaiting_remount: "warning",
};

const JOB_STATUS: Record<string, BadgeStatus> = {
  CREATED: "neutral",
  PLANNING: "info",
  RUNNING: "info",
  SUCCEEDED: "success",
  FAILED: "danger",
  CANCELED: "warning",
};

const SEGMENT_STATUS: Record<string, BadgeStatus> = {
  MOUNTED: "success",
  OK: "success",
  DRAINING: "info",
  DRAINED: "success",
  ABSENT: "neutral",
  UNDEFINED: "neutral",
  GRACEFULLY_UNMOUNTING: "warning",
  UNMOUNTING: "warning",
};

export function MooncakePhaseTag({ phase }: { phase: MooncakePhase }) {
  const { t } = useTranslation("mooncake");
  const known = phase in PHASE_STATUS;
  return <Badge size="sm" status={known ? PHASE_STATUS[phase] : "neutral"}>{t(known ? `phase.${phase}` : "phase.unknown")}</Badge>;
}

export function MooncakeJobStateTag({ state }: { state: string }) {
  const { t } = useTranslation("mooncake");
  const upper = (state || "").toUpperCase();
  const known = upper in JOB_STATUS;
  return <Badge size="sm" status={known ? JOB_STATUS[upper] : "neutral"}>{t(known ? `jobState.${upper}` : "jobState.unknown")}</Badge>;
}

export function MooncakeSegmentStatusTag({ status }: { status: string }) {
  const { t } = useTranslation("mooncake");
  const upper = (status || "").toUpperCase();
  const known = upper in SEGMENT_STATUS;
  return (
    <Badge size="sm" status={known ? SEGMENT_STATUS[upper] : "neutral"}>
      {t(known ? `segmentStatus.${upper}` : "segmentStatus.unknown", { defaultValue: upper || t("segmentStatus.unknown") })}
    </Badge>
  );
}

export function MooncakeCapacity({
  used,
  capacity,
  allocatable,
  label,
}: {
  used: number;
  capacity: number;
  allocatable?: number;
  label: string;
}) {
  const { t } = useTranslation("mooncake");
  const shown = allocatable ?? capacity;
  if (!(capacity > 0) && !(shown > 0)) return <span>—</span>;
  const percent = shown > 0 ? Math.min(100, Math.max(0, Math.round((used / shown) * 100))) : 0;
  return (
    <div className="mooncake-capacity">
      <div className="mooncake-progress-line">
        <div className="mooncake-progress-bar">
          <Progress value={percent} max={100} label={label} tone={percent >= 90 ? "warning" : "brand"} />
        </div>
        <span className="mooncake-progress-text">
          {formatBytes(used)} / {formatBytes(shown)} {t("capacity.allocatable")}
        </span>
      </div>
      {allocatable !== undefined && allocatable !== capacity && (
        <div className="mooncake-muted">{t("capacity.registered", { amount: formatBytes(capacity) })}</div>
      )}
    </div>
  );
}

export function MooncakeJobProgress({ task, compact = false }: { task: MooncakeTask; compact?: boolean }) {
  const { t } = useTranslation("mooncake");
  const state = (task.job_state || "").toUpperCase();
  const total = task.job_succeeded + task.job_failed + task.job_blocked + task.job_active;
  if (!state && !task.last_job_id) return <span>—</span>;
  const succeeded = state === "SUCCEEDED";
  const percent = succeeded ? 100 : total > 0 ? Math.round((task.job_succeeded / total) * 100) : 0;
  const tone = state === "FAILED" || state === "CANCELED" || task.job_failed > 0 ? "danger" : task.job_blocked > 0 ? "warning" : "brand";
  return (
    <div className="mooncake-progress">
      <div className="mooncake-job-line">
        <MooncakeJobStateTag state={task.job_state} />
        {!compact && (task.job_id || task.last_job_id) && <span className="mooncake-muted">{task.job_id || task.last_job_id}</span>}
      </div>
      {(total > 0 || succeeded) && (
        <div className="mooncake-progress-line">
          <div className="mooncake-progress-bar">
            <Progress value={percent} max={100} label={t("tasks.progress")} tone={tone} />
          </div>
          <span className="mooncake-progress-text">
            {t("tasks.units", {
              succeeded: task.job_succeeded,
              failed: task.job_failed,
              blocked: task.job_blocked,
              active: task.job_active,
            })}
            {task.migrated_bytes > 0 ? ` · ${t("tasks.migrated", { amount: formatBytes(task.migrated_bytes) })}` : ""}
          </span>
        </div>
      )}
    </div>
  );
}
