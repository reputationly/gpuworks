package mooncake

import (
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"gpuworks.ai/gpuworks/internal/server/store"
)

type phase string

const (
	// phaseDraining: the node is being evacuated; all known segments must be
	// DRAINING and covered by a drain job that has succeeded.
	phaseDraining phase = "draining"
	// phaseDrained: every known segment is protected by a succeeded job. A
	// node may be uninstalled now.
	phaseDrained phase = "drained"
	// phaseFailed: the master refused, the job failed or it timed out. The
	// gate stays closed until an operator retries.
	phaseFailed phase = "failed"
	// phaseRestoring: the operator made the node schedulable again. Segments
	// are being returned to OK and no stop gate is open.
	phaseRestoring phase = "restoring"
	// phaseAwaitingRemount: the client must unmount/remount a DRAINED segment.
	// The status API cannot move DRAINED back to OK, so the controller waits
	// for the segment to be observed OK again and never loops on PUT OK.
	phaseAwaitingRemount phase = "awaiting_remount"
)

const (
	maintenanceTable = "ee_mooncake_maintenance"
	segmentTable     = "ee_mooncake_segments"
	eventTable       = "ee_mooncake_events"
)

// maintenanceRow is one node's Mooncake maintenance in one pool. There is at
// most one row per (node UUID, pool name): the desired state is re-applied
// from this row until the operator ends the maintenance.
type maintenanceRow struct {
	ID            uint   `gorm:"primaryKey"`
	NodeID        uint   `gorm:"not null;index:ee_mooncake_maintenance_node_id"`
	NodeUUID      string `gorm:"size:64;not null;uniqueIndex:ee_mooncake_maintenance_node_pool,priority:1"`
	PoolName      string `gorm:"size:64;not null;uniqueIndex:ee_mooncake_maintenance_node_pool,priority:2"`
	NodeName      string `gorm:"size:255;not null;default:''"`
	NodeAddress   string `gorm:"size:128;not null;default:''"`
	NodeHostname  string `gorm:"size:255;not null;default:''"`
	Phase         string `gorm:"size:16;not null"`
	JobID         string `gorm:"size:64;not null;default:''"`
	LastJobID     string `gorm:"size:64;not null;default:''"`
	JobState      string `gorm:"size:16;not null;default:''"`
	JobSucceeded  int64  `gorm:"not null;default:0"`
	JobFailed     int64  `gorm:"not null;default:0"`
	JobBlocked    int64  `gorm:"not null;default:0"`
	JobActive     int64  `gorm:"not null;default:0"`
	MigratedBytes int64  `gorm:"not null;default:0"`
	JobMessage    string `gorm:"type:text;not null;default:''"`
	LastError     string `gorm:"type:text;not null;default:''"`
	Actor         string `gorm:"size:128;not null;default:''"`
	JobStartedAt  *time.Time
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

func (maintenanceRow) TableName() string { return maintenanceTable }

// segmentRow is one segment belonging to a maintenance. Drained is true only
// after a drain job that named the segment succeeded; JobID is the job that
// currently owns it or last owned it.
type segmentRow struct {
	ID             uint   `gorm:"primaryKey"`
	MaintenanceID  uint   `gorm:"not null;uniqueIndex:ee_mooncake_segment_task_name,priority:1"`
	Name           string `gorm:"size:255;not null;uniqueIndex:ee_mooncake_segment_task_name,priority:2"`
	Drained        bool   `gorm:"not null;default:false"`
	JobID          string `gorm:"size:64;not null;default:''"`
	ObservedStatus string `gorm:"size:32;not null;default:''"`
	CapacityBytes  int64  `gorm:"not null;default:0"`
	UsedBytes      int64  `gorm:"not null;default:0"`
	UpdatedAt      time.Time
}

func (segmentRow) TableName() string { return segmentTable }

// eventRow is the module's append-only maintenance history. It records the
// target node, the state transition and, when applicable, the job id and the
// operator. Events outlive the maintenance row itself.
type eventRow struct {
	ID        uint   `gorm:"primaryKey"`
	NodeUUID  string `gorm:"size:64;not null;index:ee_mooncake_event_node"`
	PoolName  string `gorm:"size:64;not null"`
	Action    string `gorm:"size:64;not null"`
	Phase     string `gorm:"size:16;not null"`
	JobID     string `gorm:"size:64;not null;default:''"`
	Actor     string `gorm:"size:128;not null;default:''"`
	Detail    string `gorm:"type:text;not null;default:''"`
	CreatedAt time.Time
}

func (eventRow) TableName() string { return eventTable }

// Migrations is the module's schema. Version 1 is additive and safe to
// re-apply; the extension migration runner records it under the mooncake
// namespace.
func Migrations() store.MigrationSet {
	return store.MigrationSet{
		Namespace:   moduleName,
		TablePrefix: "ee_mooncake_",
		Migrations: []store.Migration{{
			Version: 1,
			Name:    "mooncake_node_governance",
			Apply: func(tx *gorm.DB) error {
				return tx.AutoMigrate(&maintenanceRow{}, &segmentRow{}, &eventRow{})
			},
		}},
	}
}

type taskSegment struct {
	ID             uint
	Name           string
	Drained        bool
	JobID          string
	ObservedStatus string
	CapacityBytes  int64
	UsedBytes      int64
}

type task struct {
	ID            uint
	NodeID        uint
	NodeUUID      string
	PoolName      string
	NodeName      string
	NodeAddress   string
	NodeHostname  string
	Phase         phase
	JobID         string
	LastJobID     string
	JobState      string
	JobSucceeded  int64
	JobFailed     int64
	JobBlocked    int64
	JobActive     int64
	MigratedBytes int64
	JobMessage    string
	LastError     string
	Actor         string
	JobStartedAt  *time.Time
	Segments      []taskSegment
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

type event struct {
	ID        uint
	NodeUUID  string
	PoolName  string
	Action    string
	Phase     string
	JobID     string
	Actor     string
	Detail    string
	CreatedAt time.Time
}

type repository struct {
	tables *store.ExtensionTables
}

var errTaskDeleted = errors.New("mooncake: maintenance task no longer exists")

func newRepository(tables *store.ExtensionTables) *repository {
	return &repository{tables: tables}
}

func (r *repository) listTasks() ([]task, error) {
	var out []task
	err := r.tables.Read(func(db *gorm.DB) error {
		var rows []maintenanceRow
		if err := db.Order("id").Find(&rows).Error; err != nil {
			return err
		}
		var segs []segmentRow
		if err := db.Order("maintenance_id, name").Find(&segs).Error; err != nil {
			return err
		}
		byTask := map[uint][]taskSegment{}
		for _, s := range segs {
			byTask[s.MaintenanceID] = append(byTask[s.MaintenanceID], taskSegment{
				ID: s.ID, Name: s.Name, Drained: s.Drained, JobID: s.JobID, ObservedStatus: s.ObservedStatus,
				CapacityBytes: s.CapacityBytes, UsedBytes: s.UsedBytes,
			})
		}
		out = make([]task, 0, len(rows))
		for _, row := range rows {
			t := taskFromRow(row)
			t.Segments = byTask[row.ID]
			out = append(out, t)
		}
		return nil
	})
	return out, err
}

func (r *repository) tasksForNode(nodeUUID string) ([]task, error) {
	var out []task
	err := r.tables.Read(func(db *gorm.DB) error {
		var rows []maintenanceRow
		if err := db.Where("node_uuid = ?", nodeUUID).Order("id").Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		ids := make([]uint, 0, len(rows))
		for _, row := range rows {
			ids = append(ids, row.ID)
		}
		var segs []segmentRow
		if err := db.Where("maintenance_id IN ?", ids).Order("maintenance_id, name").Find(&segs).Error; err != nil {
			return err
		}
		byTask := map[uint][]taskSegment{}
		for _, s := range segs {
			byTask[s.MaintenanceID] = append(byTask[s.MaintenanceID], taskSegment{
				ID: s.ID, Name: s.Name, Drained: s.Drained, JobID: s.JobID, ObservedStatus: s.ObservedStatus,
				CapacityBytes: s.CapacityBytes, UsedBytes: s.UsedBytes,
			})
		}
		out = make([]task, 0, len(rows))
		for _, row := range rows {
			t := taskFromRow(row)
			t.Segments = byTask[row.ID]
			out = append(out, t)
		}
		return nil
	})
	return out, err
}

func taskFromRow(row maintenanceRow) task {
	return task{
		ID: row.ID, NodeID: row.NodeID, NodeUUID: row.NodeUUID, PoolName: row.PoolName,
		NodeName: row.NodeName, NodeAddress: row.NodeAddress, NodeHostname: row.NodeHostname,
		Phase: phase(row.Phase), JobID: row.JobID, LastJobID: row.LastJobID, LastError: row.LastError,
		JobState: row.JobState, JobSucceeded: row.JobSucceeded, JobFailed: row.JobFailed, JobBlocked: row.JobBlocked,
		JobActive: row.JobActive, MigratedBytes: row.MigratedBytes, JobMessage: row.JobMessage,
		Actor: row.Actor, JobStartedAt: row.JobStartedAt, CreatedAt: row.CreatedAt, UpdatedAt: row.UpdatedAt,
	}
}

// ensureTask creates the maintenance row for (node, pool) when it does not
// exist. Existing rows only get their observed node metadata refreshed; the
// controller owns their phase. created reports whether a new row was made.
func (r *repository) ensureTask(nodeInfo nodeInfo, pool string, actor string, now time.Time) (task, bool, error) {
	var (
		out     task
		created bool
	)
	err := r.tables.Write(func(tx *gorm.DB) error {
		var row maintenanceRow
		err := tx.Where("node_uuid = ? AND pool_name = ?", nodeInfo.UUID, pool).First(&row).Error
		if err == nil {
			updates := map[string]any{
				"node_id": row.NodeID, "node_name": nodeInfo.Name,
				"node_address": nodeInfo.Address, "node_hostname": nodeInfo.Hostname, "updated_at": now,
			}
			if row.NodeID != nodeInfo.ID {
				updates["node_id"] = nodeInfo.ID
			}
			if err := tx.Model(&maintenanceRow{}).Where("id = ?", row.ID).Updates(updates).Error; err != nil {
				return err
			}
			row.NodeID, row.NodeName, row.NodeAddress, row.NodeHostname, row.UpdatedAt = nodeInfo.ID, nodeInfo.Name, nodeInfo.Address, nodeInfo.Hostname, now
			out = taskFromRow(row)
			out.Segments, err = segmentsInTx(tx, row.ID)
			return err
		}
		if err != gorm.ErrRecordNotFound {
			return err
		}
		row = maintenanceRow{
			NodeID: nodeInfo.ID, NodeUUID: nodeInfo.UUID, PoolName: pool,
			NodeName: nodeInfo.Name, NodeAddress: nodeInfo.Address, NodeHostname: nodeInfo.Hostname,
			Phase: string(phaseDraining), Actor: actor, CreatedAt: now, UpdatedAt: now,
		}
		if err := tx.Create(&row).Error; err != nil {
			return err
		}
		if err := appendEventTx(tx, eventRow{
			NodeUUID: row.NodeUUID, PoolName: pool, Action: "maintenance_requested", Phase: string(phaseDraining),
			Actor: actor, CreatedAt: now, Detail: "node drain requested",
		}); err != nil {
			return err
		}
		created = true
		out = taskFromRow(row)
		return nil
	})
	return out, created, err
}

func segmentsInTx(tx *gorm.DB, maintenanceID uint) ([]taskSegment, error) {
	var rows []segmentRow
	if err := tx.Where("maintenance_id = ?", maintenanceID).Order("name").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]taskSegment, 0, len(rows))
	for _, row := range rows {
		out = append(out, taskSegment{
			ID: row.ID, Name: row.Name, Drained: row.Drained, JobID: row.JobID, ObservedStatus: row.ObservedStatus,
			CapacityBytes: row.CapacityBytes, UsedBytes: row.UsedBytes,
		})
	}
	return out, nil
}

// saveTask persists a task's state and segments. A non-empty event is
// appended in the same transaction as the state it describes.
func (r *repository) saveTask(t task, action, detail string, now time.Time) error {
	err := r.tables.Write(func(tx *gorm.DB) error {
		if t.ID == 0 {
			return fmt.Errorf("mooncake: save task without id")
		}
		var count int64
		if err := tx.Model(&maintenanceRow{}).Where("id = ?", t.ID).Count(&count).Error; err != nil {
			return err
		}
		if count == 0 {
			return errTaskDeleted
		}
		updated := tx.Model(&maintenanceRow{}).Where("id = ?", t.ID).Updates(map[string]any{
			"node_id": t.NodeID, "node_uuid": t.NodeUUID, "pool_name": t.PoolName,
			"node_name": t.NodeName, "node_address": t.NodeAddress, "node_hostname": t.NodeHostname,
			"phase": string(t.Phase), "job_id": t.JobID, "last_job_id": t.LastJobID,
			"job_state": t.JobState, "job_succeeded": t.JobSucceeded, "job_failed": t.JobFailed,
			"job_blocked": t.JobBlocked, "job_active": t.JobActive, "migrated_bytes": t.MigratedBytes,
			"job_message": t.JobMessage, "last_error": t.LastError, "actor": t.Actor,
			"job_started_at": t.JobStartedAt, "updated_at": now,
		})
		if updated.Error != nil {
			return updated.Error
		}
		if updated.RowsAffected == 0 {
			var still int64
			if err := tx.Model(&maintenanceRow{}).Where("id = ?", t.ID).Count(&still).Error; err != nil {
				return err
			}
			if still == 0 {
				return errTaskDeleted
			}
		}
		var existing []segmentRow
		if err := tx.Where("maintenance_id = ?", t.ID).Find(&existing).Error; err != nil {
			return err
		}
		byName := map[string]segmentRow{}
		for _, row := range existing {
			byName[row.Name] = row
		}
		keep := map[string]bool{}
		for _, seg := range t.Segments {
			keep[seg.Name] = true
			if row, ok := byName[seg.Name]; ok {
				if err := tx.Model(&segmentRow{}).Where("id = ?", row.ID).Updates(map[string]any{
					"drained": seg.Drained, "job_id": seg.JobID, "observed_status": seg.ObservedStatus,
					"capacity_bytes": seg.CapacityBytes, "used_bytes": seg.UsedBytes, "updated_at": now,
				}).Error; err != nil {
					return err
				}
				continue
			}
			row := segmentRow{
				MaintenanceID: t.ID, Name: seg.Name, Drained: seg.Drained, JobID: seg.JobID,
				ObservedStatus: seg.ObservedStatus, CapacityBytes: seg.CapacityBytes, UsedBytes: seg.UsedBytes, UpdatedAt: now,
			}
			if err := tx.Create(&row).Error; err != nil {
				return err
			}
		}
		for name, row := range byName {
			if keep[name] {
				continue
			}
			if err := tx.Delete(&segmentRow{}, row.ID).Error; err != nil {
				return err
			}
		}
		if action != "" {
			if err := appendEventTx(tx, eventRow{
				NodeUUID: t.NodeUUID, PoolName: t.PoolName, Action: action, Phase: string(t.Phase),
				JobID: t.JobID, Actor: t.Actor, Detail: detail, CreatedAt: now,
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		t.UpdatedAt = now
	}
	return err
}

func (r *repository) appendEvent(nodeUUID, pool, action, phaseName, jobID, actor, detail string, now time.Time) error {
	return r.tables.Write(func(tx *gorm.DB) error {
		return appendEventTx(tx, eventRow{
			NodeUUID: nodeUUID, PoolName: pool, Action: action, Phase: phaseName, JobID: jobID,
			Actor: actor, Detail: detail, CreatedAt: now,
		})
	})
}

func appendEventTx(tx *gorm.DB, row eventRow) error {
	return tx.Create(&row).Error
}

// deleteTask removes one maintenance row and its segment rows. It records
// the terminal event first, so the history remains after the task is gone.
func (r *repository) deleteTask(t task, action, detail, actor string, now time.Time) error {
	return r.tables.Write(func(tx *gorm.DB) error {
		if action != "" {
			if err := appendEventTx(tx, eventRow{
				NodeUUID: t.NodeUUID, PoolName: t.PoolName, Action: action, Phase: string(t.Phase),
				JobID: t.JobID, Actor: actor, Detail: detail, CreatedAt: now,
			}); err != nil {
				return err
			}
		}
		if err := tx.Where("maintenance_id = ?", t.ID).Delete(&segmentRow{}).Error; err != nil {
			return err
		}
		return tx.Delete(&maintenanceRow{}, t.ID).Error
	})
}

// deleteTasksForNode removes all maintenance rows of a deleted node after
// recording their terminal events. Existing event history is kept.
func (r *repository) deleteTasksForNode(nodeUUID, actor, detail string, now time.Time) (int, error) {
	removed := 0
	err := r.tables.Write(func(tx *gorm.DB) error {
		var rows []maintenanceRow
		if err := tx.Where("node_uuid = ?", nodeUUID).Order("id").Find(&rows).Error; err != nil {
			return err
		}
		for _, row := range rows {
			if err := appendEventTx(tx, eventRow{
				NodeUUID: row.NodeUUID, PoolName: row.PoolName, Action: "node_removed", Phase: row.Phase,
				JobID: row.JobID, Actor: actor, Detail: detail, CreatedAt: now,
			}); err != nil {
				return err
			}
			if err := tx.Where("maintenance_id = ?", row.ID).Delete(&segmentRow{}).Error; err != nil {
				return err
			}
			if err := tx.Delete(&maintenanceRow{}, row.ID).Error; err != nil {
				return err
			}
			removed++
		}
		return nil
	})
	return removed, err
}

// retryFailedForNode moves failed maintenance rows back to draining with a
// conditional UPDATE, so a concurrent scheduling change cannot be overwritten.
// An active job id and its start time are kept: the next reconcile must resolve
// that job before creating another one.
func (r *repository) retryFailedForNode(nodeUUID, actor string, now time.Time) (int, error) {
	retried := 0
	err := r.tables.Write(func(tx *gorm.DB) error {
		var rows []maintenanceRow
		if err := tx.Where("node_uuid = ? AND phase = ?", nodeUUID, string(phaseFailed)).Order("id").Find(&rows).Error; err != nil {
			return err
		}
		for _, row := range rows {
			updates := map[string]any{
				"phase": string(phaseDraining), "last_error": "", "actor": actor, "updated_at": now,
			}
			if row.JobID != "" {
				// A retry starts a fresh drain_timeout window for a job that
				// is still running; otherwise a large cache would time out
				// again on the very next reconcile tick.
				updates["job_started_at"] = now
			}
			result := tx.Model(&maintenanceRow{}).
				Where("id = ? AND phase = ?", row.ID, string(phaseFailed)).
				Updates(updates)
			if result.Error != nil {
				return result.Error
			}
			if result.RowsAffected == 0 {
				continue
			}
			if err := appendEventTx(tx, eventRow{
				NodeUUID: row.NodeUUID, PoolName: row.PoolName, Action: "retry_requested",
				Phase: string(phaseDraining), JobID: row.JobID, Actor: actor,
				Detail: "operator retried Mooncake maintenance", CreatedAt: now,
			}); err != nil {
				return err
			}
			retried++
		}
		return nil
	})
	return retried, err
}

func (r *repository) events(nodeUUID string, limit int) ([]event, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	var out []event
	err := r.tables.Read(func(db *gorm.DB) error {
		var rows []eventRow
		q := db.Order("id DESC").Limit(limit)
		if nodeUUID != "" {
			q = q.Where("node_uuid = ?", nodeUUID)
		}
		if err := q.Find(&rows).Error; err != nil {
			return err
		}
		out = make([]event, 0, len(rows))
		for _, row := range rows {
			out = append(out, event{
				ID: row.ID, NodeUUID: row.NodeUUID, PoolName: row.PoolName, Action: row.Action,
				Phase: row.Phase, JobID: row.JobID, Actor: row.Actor, Detail: row.Detail, CreatedAt: row.CreatedAt,
			})
		}
		return nil
	})
	return out, err
}

// nodeInfo is the part of a GPUWorks node the controller needs. It is copied
// at the lifecycle hook so the controller's table needs no foreign key into
// core node rows.
type nodeInfo struct {
	ID      uint
	UUID    string
	Name    string
	Address string
	// Addresses are all control-plane observed host addresses for the node.
	// Address is the first one, kept for the maintenance row's display field.
	Addresses  []string
	Hostname   string
	Scheduling store.NodeScheduling
}
