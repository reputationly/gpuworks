import assert from "node:assert/strict";
import { afterEach, test } from "node:test";
import React from "react";
import { I18nextProvider } from "react-i18next";
import { createI18n, dom } from "./helpers/dom.ts";
import { trackMessageChannels } from "./helpers/trackedMessageChannels.ts";
import type { MooncakeInventoryGroup, MooncakeStatus, MooncakeTask } from "../src/api/mooncake.ts";

Object.defineProperty(globalThis, "Document", { value: dom.window.Document, configurable: true });
const closeChannels = trackMessageChannels();
const { i18n } = await createI18n(["mooncake", "common"]);
const { cleanup, fireEvent, render, screen, waitFor } = await import("@testing-library/react");
const { default: userEvent } = await import("@testing-library/user-event");
const { MemoryRouter } = await import("react-router-dom");
const { message } = await import("antd");
const { mooncakeApi } = await import("../src/api/mooncake.ts");
const { default: MooncakePage } = await import("../src/pages/mooncake/MooncakePage.tsx");
const { default: NodeMooncakeCard } = await import("../src/pages/nodes/NodeMooncakeCard.tsx");

const baseTask = (overrides: Partial<MooncakeTask> = {}): MooncakeTask => ({
  node_uuid: "node-a",
  node_name: "node-a",
  pool: "primary",
  phase: "failed",
  job_id: "",
  last_job_id: "job-000001",
  job_state: "FAILED",
  job_succeeded: 1,
  job_failed: 1,
  job_blocked: 0,
  job_active: 0,
  migrated_bytes: 1024,
  job_message: "not enough target capacity",
  last_error: "not enough target capacity",
  actor: "admin",
  created_at: "2026-12-29T01:00:00Z",
  updated_at: "2026-12-29T01:02:00Z",
  segments: [
    { name: "seg-a", drained: false, observed_status: "DRAINING", job_id: "job-000001", capacity_bytes: 4294967296, used_bytes: 1073741824 },
  ],
  ...overrides,
});

const failedTask = baseTask();
const drainedTask = baseTask({
  node_uuid: "node-b", node_name: "node-b", phase: "drained", job_state: "SUCCEEDED",
  job_succeeded: 2, job_failed: 0, last_error: "", job_message: "",
  segments: [{ name: "seg-b", drained: true, observed_status: "DRAINING", job_id: "job-000002", capacity_bytes: 4294967296, used_bytes: 0 }],
});

const awaitingTask = baseTask({
  node_uuid: "node-c", node_name: "node-c", phase: "awaiting_remount", last_error: "",
  job_id: "", job_state: "SUCCEEDED", job_succeeded: 1, job_failed: 0, job_message: "",
  segments: [{ name: "seg-c", drained: true, observed_status: "DRAINED", job_id: "", capacity_bytes: 4294967296, used_bytes: 0 }],
});

const GIB = 1024 ** 3;

const nodeGroup: MooncakeInventoryGroup = {
  pool: "primary", node_uuid: "node-a", node_name: "node-a", kind: "owned", managed: true, blocking: false, protected: false,
  segment_count: 1, capacity_bytes: 4 * GIB, allocatable_bytes: 4 * GIB, used_bytes: GIB,
  segments: [{ name: "seg-a", status: "OK", kind: "owned", capacity_bytes: 4 * GIB, allocatable_bytes: 4 * GIB, used_bytes: GIB }],
};
const unknownGroup: MooncakeInventoryGroup = {
  pool: "primary", label: "seg-unmanaged", kind: "unknown", reason: "no GPUWorks node has address \"198.51.100.20\"",
  managed: false, blocking: true, segment_count: 1, capacity_bytes: 2 * GIB, allocatable_bytes: 2 * GIB, used_bytes: 0,
  segments: [{ name: "seg-unmanaged", status: "OK", kind: "unknown", capacity_bytes: 2 * GIB, allocatable_bytes: 2 * GIB, used_bytes: 0 }],
};
const externalGroup: MooncakeInventoryGroup = {
  pool: "primary", label: "seg-foreign", kind: "external", reason: "declared in foreign_segments",
  managed: false, external: true, blocking: false, segment_count: 1, capacity_bytes: GIB, allocatable_bytes: GIB, used_bytes: 0,
  segments: [{ name: "seg-foreign", status: "OK", kind: "external", capacity_bytes: GIB, allocatable_bytes: GIB, used_bytes: 0 }],
};
const drainedUnknownGroup: MooncakeInventoryGroup = {
  pool: "primary", label: "seg-orphan", kind: "unknown", reason: "node_segments maps it to a node that no longer exists",
  managed: false, blocking: false, segment_count: 1, capacity_bytes: 2 * GIB, allocatable_bytes: 0, used_bytes: 0,
  segments: [{ name: "seg-orphan", status: "DRAINED", kind: "unknown", capacity_bytes: 2 * GIB, allocatable_bytes: 0, used_bytes: 0 }],
};

const status = (): MooncakeStatus => ({
  mode: "enforce",
  pools: [{
    name: "primary", protected_nodes: [], checked: true, reachable: true,
    last_checked_at: "2026-12-29T01:03:00Z", last_ok_at: "2026-12-29T01:03:00Z",
    segment_count: 4, mapped_segments: 1, unmapped_segments: 1, drained_unknown_segments: 1,
    external_segments: 1, capacity_bytes: 9 * GIB, allocatable_bytes: 7 * GIB,
    used_bytes: GIB, free_bytes: 6 * GIB, inventory_stale: false, inventory_updated_at: "2026-12-29T01:03:00Z",
  }],
  inventory: [nodeGroup, externalGroup, drainedUnknownGroup, unknownGroup],
  inventory_refreshed_at: "2026-12-29T01:03:00Z",
  tasks: [failedTask, drainedTask],
});

const original = { ...mooncakeApi };

afterEach(() => {
  cleanup();
  message.destroy();
  Object.assign(mooncakeApi, original);
});

function renderPage() {
  render(
    <I18nextProvider i18n={i18n}>
      <MemoryRouter initialEntries={["/mooncake"]}>
        <MooncakePage />
      </MemoryRouter>
    </I18nextProvider>,
  );
}

test("the Mooncake page shows pool health, maintenance tasks and a task history, and retries a failed drain", async () => {
  let retried = 0;
  let statusCalls = 0;
  mooncakeApi.status = async () => {
    statusCalls++;
    return status();
  };
  mooncakeApi.events = async () => ({
    events: [{
      id: 1, node_uuid: "node-a", pool: "primary", action: "drain_failed", phase: "failed",
      job_id: "job-000001", actor: "admin", detail: "not enough target capacity", created_at: "2026-12-29T01:02:00Z",
    }],
  });
  mooncakeApi.retry = async (node) => {
    retried++;
    assert.equal(node, "node-a");
    return { retried: 1, tasks: [{ ...failedTask, phase: "draining" }] };
  };
  renderPage();

  await screen.findByText("Reachable");
  assert.ok(screen.getByText("Reachable"));
  assert.ok(screen.getAllByText("primary").length >= 1);
  assert.ok(screen.getAllByText("Failed").length >= 1);
  assert.ok(screen.getAllByText("Drained").length >= 1);
  assert.ok(screen.getByText("Node-local Mooncake pools"));
  assert.ok(screen.getByText("Unknown owner"));
  assert.ok(screen.getByText("Drained, no owner"));
  assert.ok(screen.getByText("Declared external"));
  assert.ok(screen.getAllByRole("progressbar", { name: "Pool usage" }).length >= 1);
  assert.ok(screen.getAllByRole("progressbar", { name: "Capacity usage" }).length >= 1);
  assert.ok(screen.getAllByRole("button", { name: "Retry drain" }).length === 1);

  fireEvent.click(screen.getByRole("button", { name: "Retry drain" }));
  await waitFor(() => assert.equal(retried, 1));
  await waitFor(() => assert.ok(statusCalls >= 2));

  fireEvent.click(screen.getAllByRole("button", { name: "Details" })[0]);
  await screen.findByText("Mooncake maintenance");
  assert.ok(screen.getAllByText("seg-a").length >= 1);
  assert.ok(await screen.findByText("Drain failed"));
  assert.ok(screen.getAllByText("not enough target capacity").length >= 1);
});

test("the node detail card keeps its link and retry action local", async () => {
  let retried = 0;
  mooncakeApi.status = async (node) => {
    assert.equal(node, "node-a");
    return { ...status(), tasks: [failedTask], inventory: [nodeGroup] };
  };
  mooncakeApi.retry = async () => {
    retried++;
    return { retried: 1, tasks: [{ ...failedTask, phase: "draining" }] };
  };
  render(
    <I18nextProvider i18n={i18n}>
      <MemoryRouter initialEntries={["/nodes"]}>
        <NodeMooncakeCard nodeUUID="node-a" />
      </MemoryRouter>
    </I18nextProvider>,
  );
  await screen.findByText("Node-local capacity");
  assert.ok(screen.getAllByText("primary").length >= 1);
  assert.ok(screen.getByText("Node-local capacity"));
  assert.ok(screen.getAllByRole("progressbar", { name: "Capacity usage" }).length >= 1);
  const link = screen.getByRole("link", { name: "Open Mooncake" });
  assert.equal(link.getAttribute("href"), "/mooncake?node=node-a");
  fireEvent.click(screen.getByRole("button", { name: "Retry drain" }));
  await waitFor(() => assert.equal(retried, 1));
});

test("a DRAINED restore waits for the client remount and explains the step", async () => {
  mooncakeApi.status = async () => ({ ...status(), tasks: [awaitingTask] });
  const user = userEvent.setup();
  renderPage();
  await screen.findByText("Awaiting remount");
  assert.ok(screen.getByText("Awaiting remount"));
  assert.equal(screen.queryByRole("button", { name: "Retry drain" }), null);
  fireEvent.click(screen.getByRole("button", { name: "Details" }));
  await screen.findByText("Mooncake maintenance");
  assert.ok(await screen.findByText("Waiting for the Mooncake client to remount"));
  assert.ok(screen.getByText(/The master cannot change DRAINED back to OK/));
  assert.ok(screen.getByText(/Stop mooncake_client cleanly/));
  assert.ok(screen.getByText(/wait about 1 minute/));
  assert.equal(screen.queryByText(/P2PHANDSHAKE/), null);
  await user.hover(screen.getByRole("button", { name: i18n.t("helpTip.label", { ns: "common" }) }));
  const tip = await screen.findByRole("tooltip");
  assert.match(tip.textContent ?? "", /Duplicate rpc_meta key/);
});

test("the page renders a load failure when the module is not enabled", async () => {
  mooncakeApi.status = async () => {
    throw new Error("Mooncake governance is not enabled");
  };
  renderPage();
  assert.ok(await screen.findByText(/Could not load Mooncake state/));
});

// Ensure the helper close runs even if the process exits through a failed assertion.
process.on("exit", () => closeChannels());
