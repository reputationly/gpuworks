package mooncake

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
)

// fakeMaster is a behaviorally faithful stand-in for the Mooncake master
// control API used by this package's tests. It validates the operations the
// module performs and keeps segment/job state so tests can drive failure,
// restart and capacity-free paths deterministically.
type fakeMaster struct {
	mu               sync.Mutex
	segments         map[string]*fakeSegment
	jobs             map[string]*fakeJob
	nextJob          int
	down             bool
	conflictJobs     int
	segmentListCalls int
	server           *httptest.Server
}

type fakeSegment struct {
	name       string
	teEndpoint string
	status     string
	capacity   int64
	used       int64
}

type fakeJob struct {
	id        string
	segments  []string
	targets   []string
	state     string
	succeeded int64
	failed    int64
	blocked   int64
	active    int64
	migrated  int64
	message   string
}

func newFakeMaster(t *testing.T) *fakeMaster {
	t.Helper()
	f := &fakeMaster{segments: map[string]*fakeSegment{}, jobs: map[string]*fakeJob{}}
	mux := http.NewServeMux()
	mux.HandleFunc("/get_segments_detail", f.handleSegments)
	mux.HandleFunc("/api/v1/segments/status", f.handleSegmentStatus)
	mux.HandleFunc("/api/v1/drain_jobs", f.handleDrainJobs)
	mux.HandleFunc("/api/v1/drain_jobs/query", f.handleDrainJobQuery)
	mux.HandleFunc("/api/v1/drain_jobs/cancel", f.handleDrainJobCancel)
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeMaster) addSegment(name, endpoint string, capacity, used int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.segments[name] = &fakeSegment{name: name, teEndpoint: endpoint, status: segmentOK, capacity: capacity, used: used}
}

func (f *fakeMaster) removeSegment(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.segments, name)
}

func (f *fakeMaster) setSegmentStatus(name, status string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if segment := f.segments[name]; segment != nil {
		segment.status = status
	}
}

func (f *fakeMaster) segmentStatus(name string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if segment := f.segments[name]; segment != nil {
		return segment.status
	}
	return ""
}

func (f *fakeMaster) setDown(down bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.down = down
}

// conflictNextDrainJob makes the next valid job creation return the 409 the
// real master uses when a segment's state changed after the controller listed
// it. Nothing is modified, so a later reconcile can succeed.
func (f *fakeMaster) conflictNextDrainJob() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.conflictJobs++
}

func (f *fakeMaster) segmentLists() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.segmentListCalls
}

func (f *fakeMaster) jobIDs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, 0, len(f.jobs))
	for id := range f.jobs {
		out = append(out, id)
	}
	sort.Strings(out)
	return out
}

func (f *fakeMaster) latestJob() *fakeJob {
	f.mu.Lock()
	defer f.mu.Unlock()
	var latest *fakeJob
	for _, job := range f.jobs {
		if latest == nil || job.id > latest.id {
			latest = job
		}
	}
	if latest == nil {
		return nil
	}
	copy := *latest
	return &copy
}

func (f *fakeMaster) jobByID(id string) *fakeJob {
	f.mu.Lock()
	defer f.mu.Unlock()
	job := f.jobs[id]
	if job == nil {
		return nil
	}
	copy := *job
	copy.segments = append([]string(nil), job.segments...)
	copy.targets = append([]string(nil), job.targets...)
	return &copy
}

func (f *fakeMaster) setJobState(id, state string, message string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	job := f.jobs[id]
	if job == nil {
		return
	}
	job.state = state
	job.message = message
	switch state {
	case jobSuccess:
		job.succeeded++
		job.active = 0
		for _, name := range job.segments {
			if segment := f.segments[name]; segment != nil && segment.status != "UNMOUNTING" {
				segment.status = segmentDrained
			}
		}
	case jobFailed, jobCanceled:
		job.failed++
		job.active = 0
		for _, name := range job.segments {
			segment := f.segments[name]
			if segment == nil || segment.status == "UNMOUNTING" {
				continue
			}
			if state == jobCanceled || segment.status == segmentDraining {
				segment.status = segmentOK
			}
		}
	}
}

// setJobActive makes a non-terminal job RUNNING with active migrations. The
// real master refuses cancellation while any migration task is in flight.
func (f *fakeMaster) setJobActive(id string, active int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	job := f.jobs[id]
	if job == nil || job.state == jobSuccess || job.state == jobFailed || job.state == jobCanceled {
		return
	}
	job.active = active
	if active > 0 {
		job.state = jobRunning
	}
}

// remountSegment simulates the client unmounting a drained segment and
// mounting a fresh one under the same name. It is never reachable through the
// module's master API.
func (f *fakeMaster) remountSegment(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if segment := f.segments[name]; segment != nil {
		segment.status = segmentOK
	}
}

func writeFakeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func fakeError(w http.ResponseWriter, status, code int, message string) {
	writeFakeJSON(w, status, map[string]any{"success": false, "error_code": code, "error_message": message})
}

func (f *fakeMaster) unavailable(w http.ResponseWriter) bool {
	f.mu.Lock()
	down := f.down
	f.mu.Unlock()
	if down {
		fakeError(w, http.StatusServiceUnavailable, -1, "master unavailable")
		return true
	}
	return false
}

func (f *fakeMaster) handleSegments(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}
	if f.unavailable(w) {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.segmentListCalls++
	names := make([]string, 0, len(f.segments))
	for name := range f.segments {
		names = append(names, name)
	}
	sort.Strings(names)
	segments := make([]map[string]any, 0, len(names))
	for _, name := range names {
		segment := f.segments[name]
		used, capacity := segment.used, segment.capacity
		if segment.status != segmentOK {
			// Real master removes the allocator from a segment in any non-OK
			// state before /get_segments_detail reads its counters.
			used, capacity = 0, 0
		}
		segments = append(segments, map[string]any{
			"segment_name": segment.name, "segment_id": "id-" + segment.name,
			"client_id": "client-" + segment.name, "size_bytes": segment.capacity,
			"te_endpoint": segment.teEndpoint, "protocol": "rdma", "status": segment.status,
			"allocator_used_bytes": used, "allocator_capacity_bytes": capacity,
		})
	}
	writeFakeJSON(w, http.StatusOK, map[string]any{"total_segments": len(segments), "segments": segments})
}

func fakeSegmentStatusCode(name string) (int, string) {
	switch name {
	case segmentOK:
		return 1, segmentOK
	case segmentDraining:
		return 2, segmentDraining
	case segmentDrained:
		return 3, segmentDrained
	case "GRACEFULLY_UNMOUNTING":
		return 4, "GRACEFULLY_UNMOUNTING"
	case "UNMOUNTING":
		return 5, "UNMOUNTING"
	}
	return 0, "UNDEFINED"
}

func (f *fakeMaster) activeJobFor(segment string) *fakeJob {
	for _, job := range f.jobs {
		switch job.state {
		case jobSuccess, jobFailed, jobCanceled:
			continue
		}
		for _, source := range job.segments {
			if source == segment {
				return job
			}
		}
	}
	return nil
}

func (f *fakeMaster) handleSegmentStatus(w http.ResponseWriter, r *http.Request) {
	if f.unavailable(w) {
		return
	}
	name := r.URL.Query().Get("segment")
	if name == "" {
		fakeError(w, http.StatusBadRequest, -2, "segment is required")
		return
	}
	f.mu.Lock()
	segment := f.segments[name]
	f.mu.Unlock()
	if segment == nil {
		fakeError(w, http.StatusNotFound, -3, "SEGMENT_NOT_FOUND")
		return
	}
	switch r.Method {
	case http.MethodGet:
		f.mu.Lock()
		status := segment.status
		f.mu.Unlock()
		code, statusName := fakeSegmentStatusCode(status)
		writeFakeJSON(w, http.StatusOK, map[string]any{"success": true, "segment": name, "status": code, "status_name": statusName})
	case http.MethodPut:
		var body struct {
			Status string `json:"status"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || (body.Status != segmentOK && body.Status != segmentDraining) {
			fakeError(w, http.StatusBadRequest, -4, "status must be OK or DRAINING")
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.activeJobFor(name) != nil {
			fakeError(w, http.StatusConflict, -5, "segment has an unfinished drain job")
			return
		}
		if segment.status != segmentOK && segment.status != segmentDraining {
			fakeError(w, http.StatusConflict, -5, "segment is in a status that cannot be changed")
			return
		}
		segment.status = body.Status
		code, statusName := fakeSegmentStatusCode(body.Status)
		writeFakeJSON(w, http.StatusOK, map[string]any{"success": true, "segment": name, "status": code, "status_name": statusName})
	default:
		http.NotFound(w, r)
	}
}

func (f *fakeMaster) handleDrainJobs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}
	if f.unavailable(w) {
		return
	}
	var body struct {
		Segments       []string `json:"segments"`
		TargetSegments []string `json:"target_segments"`
		MaxConcurrency int      `json:"max_concurrency"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil || len(body.Segments) == 0 || body.MaxConcurrency == 0 {
		fakeError(w, http.StatusBadRequest, -6, "segments are required")
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.conflictJobs > 0 {
		f.conflictJobs--
		fakeError(w, http.StatusConflict, -9, "target segment is not allocatable: state changed after the listing")
		return
	}
	seen := map[string]bool{}
	for _, name := range body.Segments {
		if seen[name] {
			fakeError(w, http.StatusBadRequest, -6, "segments repeat "+name)
			return
		}
		seen[name] = true
		if f.segments[name] == nil {
			fakeError(w, http.StatusBadRequest, -7, "unknown segment "+name)
			return
		}
		if f.activeJobFor(name) != nil {
			fakeError(w, http.StatusConflict, -8, "segment already has an unfinished drain job: "+name)
			return
		}
		if f.segments[name].status != segmentOK {
			fakeError(w, http.StatusConflict, -8, "drain source must be OK: "+name)
			return
		}
	}
	for _, name := range body.TargetSegments {
		if seen[name] {
			fakeError(w, http.StatusBadRequest, -9, "target segment is also a source: "+name)
			return
		}
		if f.segments[name] == nil {
			fakeError(w, http.StatusBadRequest, -9, "unknown target segment "+name)
			return
		}
		if f.segments[name].status != segmentOK {
			fakeError(w, http.StatusConflict, -9, "target segment is not allocatable: "+name)
			return
		}
	}
	for _, name := range body.Segments {
		f.segments[name].status = segmentDraining
	}
	f.nextJob++
	job := &fakeJob{
		id: fmt.Sprintf("job-%06d", f.nextJob), segments: append([]string(nil), body.Segments...),
		targets: append([]string(nil), body.TargetSegments...), state: jobCreated,
	}
	f.jobs[job.id] = job
	writeFakeJSON(w, http.StatusOK, map[string]any{"success": true, "job_id": job.id, "status": job.state})
}

func (f *fakeMaster) handleDrainJobQuery(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}
	if f.unavailable(w) {
		return
	}
	id := r.URL.Query().Get("job_id")
	if id == "" {
		fakeError(w, http.StatusBadRequest, -10, "job_id is required")
		return
	}
	f.mu.Lock()
	job := f.jobs[id]
	f.mu.Unlock()
	if job == nil {
		fakeError(w, http.StatusNotFound, -11, "JOB_NOT_FOUND")
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	code := 0
	switch job.state {
	case jobCreated:
		code = 0
	case jobPlanning:
		code = 1
	case jobRunning:
		code = 2
	case jobSuccess:
		code = 3
	case jobFailed:
		code = 4
	case jobCanceled:
		code = 5
	}
	writeFakeJSON(w, http.StatusOK, map[string]any{
		"success": true, "job_id": job.id, "type": 0, "type_name": "DRAIN",
		"status": code, "status_name": job.state, "segments": job.segments,
		"succeeded_units": job.succeeded, "failed_units": job.failed, "blocked_units": job.blocked,
		"active_units": job.active, "migrated_bytes": job.migrated, "message": job.message,
	})
}

func (f *fakeMaster) handleDrainJobCancel(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.NotFound(w, r)
		return
	}
	if f.unavailable(w) {
		return
	}
	id := r.URL.Query().Get("job_id")
	f.mu.Lock()
	defer f.mu.Unlock()
	job := f.jobs[id]
	if job == nil {
		fakeError(w, http.StatusNotFound, -12, "JOB_NOT_FOUND")
		return
	}
	if job.state == jobSuccess || job.state == jobFailed || job.state == jobCanceled {
		fakeError(w, http.StatusConflict, -13, "job is already terminal")
		return
	}
	if job.active > 0 {
		fakeError(w, http.StatusConflict, -13, "job has active migration tasks")
		return
	}
	job.state = jobCanceled
	job.message = "Drain job canceled"
	job.failed++
	for _, name := range job.segments {
		if segment := f.segments[name]; segment != nil && segment.status != "UNMOUNTING" {
			segment.status = segmentOK
		}
	}
	writeFakeJSON(w, http.StatusOK, map[string]any{"success": true, "job_id": job.id, "status": jobCanceled})
}

// nameInList is a small test readability helper.
func nameInList(name string, list []string) bool {
	for _, value := range list {
		if strings.EqualFold(value, name) {
			return true
		}
	}
	return false
}
