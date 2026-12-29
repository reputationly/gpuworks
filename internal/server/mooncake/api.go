package mooncake

import (
	"context"
	"encoding/json"
	"net/http"
	"sort"
	"time"

	"github.com/go-chi/chi/v5"

	"gpuworks.ai/gpuworks/internal/server/api"
	"gpuworks.ai/gpuworks/internal/server/messages"
)

type statusResponse struct {
	Mode          string           `json:"mode"`
	Pools         []poolStatusView `json:"pools"`
	Tasks         []taskView       `json:"tasks"`
	NodeProtected *bool            `json:"node_protected,omitempty"`
}

type poolStatusView struct {
	Name           string    `json:"name"`
	ProtectedNodes []string  `json:"protected_nodes"`
	Checked        bool      `json:"checked"`
	Reachable      bool      `json:"reachable"`
	LastError      string    `json:"last_error,omitempty"`
	LastCheckedAt  time.Time `json:"last_checked_at,omitempty"`
	LastOKAt       time.Time `json:"last_ok_at,omitempty"`
}

type taskView struct {
	NodeUUID      string        `json:"node_uuid"`
	NodeName      string        `json:"node_name"`
	Pool          string        `json:"pool"`
	Phase         string        `json:"phase"`
	JobID         string        `json:"job_id"`
	LastJobID     string        `json:"last_job_id"`
	JobState      string        `json:"job_state"`
	JobSucceeded  int64         `json:"job_succeeded"`
	JobFailed     int64         `json:"job_failed"`
	JobBlocked    int64         `json:"job_blocked"`
	JobActive     int64         `json:"job_active"`
	MigratedBytes int64         `json:"migrated_bytes"`
	JobMessage    string        `json:"job_message,omitempty"`
	JobStartedAt  *time.Time    `json:"job_started_at,omitempty"`
	LastError     string        `json:"last_error,omitempty"`
	Actor         string        `json:"actor,omitempty"`
	CreatedAt     time.Time     `json:"created_at"`
	UpdatedAt     time.Time     `json:"updated_at"`
	Segments      []segmentView `json:"segments"`
}

type segmentView struct {
	Name           string `json:"name"`
	Drained        bool   `json:"drained"`
	ObservedStatus string `json:"observed_status"`
	JobID          string `json:"job_id"`
	CapacityBytes  int64  `json:"capacity_bytes"`
	UsedBytes      int64  `json:"used_bytes"`
}

type eventView struct {
	ID        uint      `json:"id"`
	NodeUUID  string    `json:"node_uuid"`
	Pool      string    `json:"pool"`
	Action    string    `json:"action"`
	Phase     string    `json:"phase"`
	JobID     string    `json:"job_id"`
	Actor     string    `json:"actor,omitempty"`
	Detail    string    `json:"detail,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

type eventsResponse struct {
	Events []eventView `json:"events"`
}

type retryResponse struct {
	Retried int        `json:"retried"`
	Tasks   []taskView `json:"tasks"`
}

type errorView struct {
	Code   string         `json:"code"`
	Error  string         `json:"error"`
	Params map[string]any `json:"params,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeProductError(w http.ResponseWriter, status int, err *messages.ProductError) {
	writeJSON(w, status, errorView{Code: err.Code(), Error: err.Error(), Params: err.Params()})
}

func (m *Module) statusRoute() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tasks, err := m.repo.listTasks()
		if err != nil {
			m.log.Warn("mooncake status read failed", "err", err)
			writeProductError(w, http.StatusInternalServerError, messages.NewProductError(messages.ErrorInternal, "could not read Mooncake maintenance state", nil))
			return
		}
		node := r.URL.Query().Get("node")
		views := make([]taskView, 0, len(tasks))
		for _, t := range tasks {
			if node != "" && t.NodeUUID != node {
				continue
			}
			views = append(views, taskViewOf(t))
		}
		sort.Slice(views, func(i, j int) bool {
			if views[i].NodeName != views[j].NodeName {
				return views[i].NodeName < views[j].NodeName
			}
			return views[i].Pool < views[j].Pool
		})
		resp := statusResponse{Mode: m.cfg.mode, Pools: m.poolStatuses(), Tasks: views}
		if node != "" {
			protected := m.nodeProtected(node)
			resp.NodeProtected = &protected
		}
		writeJSON(w, http.StatusOK, resp)
	})
}

func (m *Module) eventsRoute() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		node := r.URL.Query().Get("node")
		rows, err := m.repo.events(node, 100)
		if err != nil {
			m.log.Warn("mooncake events read failed", "err", err)
			writeProductError(w, http.StatusInternalServerError, messages.NewProductError(messages.ErrorInternal, "could not read Mooncake maintenance history", nil))
			return
		}
		views := make([]eventView, 0, len(rows))
		for _, row := range rows {
			views = append(views, eventView{
				ID: row.ID, NodeUUID: row.NodeUUID, Pool: row.PoolName, Action: row.Action, Phase: row.Phase,
				JobID: row.JobID, Actor: row.Actor, Detail: row.Detail, CreatedAt: row.CreatedAt,
			})
		}
		writeJSON(w, http.StatusOK, eventsResponse{Events: views})
	})
}

func (m *Module) retryRoute() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		nodeUUID := chi.URLParam(r, "uuid")
		actor := api.RequestAudit(r.Context(), "mooncake.drain_retry").ActorName
		retried, tasks, err := m.retryNode(r.Context(), nodeUUID, actor)
		if err != nil {
			m.log.Warn("mooncake retry failed", "node_uuid", nodeUUID, "err", err)
			writeProductError(w, http.StatusInternalServerError, messages.NewProductError(messages.ErrorInternal, "could not retry Mooncake maintenance", nil))
			return
		}
		if retried == 0 {
			writeProductError(w, http.StatusConflict, messages.NewProductError(messages.ErrorMooncakeNoFailedTask,
				"this node has no failed Mooncake drain to retry", nil))
			return
		}
		views := make([]taskView, 0, len(tasks))
		for _, t := range tasks {
			views = append(views, taskViewOf(t))
		}
		writeJSON(w, http.StatusOK, retryResponse{Retried: retried, Tasks: views})
	})
}

func (m *Module) poolStatuses() []poolStatusView {
	out := make([]poolStatusView, 0, len(m.cfg.pools))
	for _, p := range m.cfg.pools {
		h := m.poolHealth(p.name)
		protected := make([]string, 0, len(p.protected))
		for node := range p.protected {
			protected = append(protected, node)
		}
		sort.Strings(protected)
		view := poolStatusView{
			Name: p.name, ProtectedNodes: protected, Checked: !h.LastChecked.IsZero(),
			Reachable: h.Reachable, LastError: h.LastError, LastCheckedAt: h.LastChecked, LastOKAt: h.LastOK,
		}
		out = append(out, view)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func taskViewOf(t task) taskView {
	segments := make([]segmentView, 0, len(t.Segments))
	for _, seg := range t.Segments {
		segments = append(segments, segmentView{
			Name: seg.Name, Drained: seg.Drained, ObservedStatus: seg.ObservedStatus, JobID: seg.JobID,
			CapacityBytes: seg.CapacityBytes, UsedBytes: seg.UsedBytes,
		})
	}
	sort.Slice(segments, func(i, j int) bool { return segments[i].Name < segments[j].Name })
	return taskView{
		NodeUUID: t.NodeUUID, NodeName: t.NodeName, Pool: t.PoolName, Phase: string(t.Phase),
		JobID: t.JobID, LastJobID: t.LastJobID, JobState: t.JobState,
		JobSucceeded: t.JobSucceeded, JobFailed: t.JobFailed, JobBlocked: t.JobBlocked,
		JobActive: t.JobActive, MigratedBytes: t.MigratedBytes, JobMessage: t.JobMessage,
		JobStartedAt: t.JobStartedAt, LastError: t.LastError, Actor: t.Actor,
		CreatedAt: t.CreatedAt, UpdatedAt: t.UpdatedAt, Segments: segments,
	}
}

// retryNode turns failed maintenance tasks for one node back into draining
// tasks and wakes the controller. Only a task in the failed phase is
// retried; a running job or a completed/restoring task is left alone.
func (m *Module) retryNode(_ context.Context, nodeUUID, actor string) (int, []task, error) {
	unlock := m.locks.lock(nodeUUID)
	defer unlock()
	tasks, err := m.repo.tasksForNode(nodeUUID)
	if err != nil {
		return 0, nil, err
	}
	now := m.now().UTC()
	retried := 0
	for i := range tasks {
		t := tasks[i]
		if t.Phase != phaseFailed {
			continue
		}
		t.Phase = phaseDraining
		t.LastError = ""
		t.JobStartedAt = nil
		if t.JobID != "" {
			t.LastJobID = t.JobID
			t.JobID = ""
		}
		if actor != "" {
			t.Actor = actor
		}
		if err := m.repo.saveTask(t, "retry_requested", "operator retried Mooncake maintenance", now); err != nil {
			return retried, nil, err
		}
		tasks[i] = t
		retried++
	}
	if retried > 0 {
		m.signal()
	}
	return retried, tasks, nil
}
