package mooncake

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	segmentOK       = "OK"
	segmentDraining = "DRAINING"
	segmentDrained  = "DRAINED"

	jobCreated  = "CREATED"
	jobPlanning = "PLANNING"
	jobRunning  = "RUNNING"
	jobSuccess  = "SUCCEEDED"
	jobFailed   = "FAILED"
	jobCanceled = "CANCELED"

	maxResponseBytes = 8 << 20
)

// Segment is one entry of GET /get_segments_detail.
type Segment struct {
	Name                   string  `json:"segment_name"`
	SegmentID              string  `json:"segment_id"`
	ClientID               string  `json:"client_id"`
	BaseAddress            string  `json:"base_address"`
	SizeBytes              int64   `json:"size_bytes"`
	SizeHuman              string  `json:"size_human"`
	TEEndpoint             string  `json:"te_endpoint"`
	Protocol               string  `json:"protocol"`
	Status                 string  `json:"status"`
	AllocatorUsedBytes     int64   `json:"allocator_used_bytes"`
	AllocatorCapacityBytes int64   `json:"allocator_capacity_bytes"`
	AllocatorUsagePercent  float64 `json:"allocator_usage_percent"`
}

// SegmentStatus is the lifecycle answer of /api/v1/segments/status.
type SegmentStatus struct {
	Success    bool   `json:"success"`
	Segment    string `json:"segment"`
	Status     int    `json:"status"`
	StatusName string `json:"status_name"`
}

// DrainJobRequest is the body of POST /api/v1/drain_jobs.
type DrainJobRequest struct {
	Segments       []string `json:"segments"`
	TargetSegments []string `json:"target_segments,omitempty"`
	MaxConcurrency int      `json:"max_concurrency,omitempty"`
}

// CreatedDrainJob is the answer of POST /api/v1/drain_jobs.
type CreatedDrainJob struct {
	Success bool   `json:"success"`
	JobID   string `json:"job_id"`
	Status  string `json:"status"`
}

// DrainJob is the progress answer of GET /api/v1/drain_jobs/query.
type DrainJob struct {
	Success       bool     `json:"success"`
	JobID         string   `json:"job_id"`
	Status        int      `json:"status"`
	StatusName    string   `json:"status_name"`
	Segments      []string `json:"segments"`
	Succeeded     int64    `json:"succeeded_units"`
	Failed        int64    `json:"failed_units"`
	Blocked       int64    `json:"blocked_units"`
	Active        int64    `json:"active_units"`
	MigratedBytes int64    `json:"migrated_bytes"`
	Message       string   `json:"message"`
}

// CanceledDrainJob is the answer of POST /api/v1/drain_jobs/cancel.
type CanceledDrainJob struct {
	Success bool   `json:"success"`
	JobID   string `json:"job_id"`
	Status  string `json:"status"`
}

// State normalizes the name of the job's state. The v1 API sends both a
// numeric status and its name; the name wins when present.
func (j DrainJob) State() string {
	if j.StatusName != "" {
		return strings.ToUpper(j.StatusName)
	}
	switch j.Status {
	case 0:
		return jobCreated
	case 1:
		return jobPlanning
	case 2:
		return jobRunning
	case 3:
		return jobSuccess
	case 4:
		return jobFailed
	case 5:
		return jobCanceled
	default:
		return fmt.Sprintf("UNKNOWN_%d", j.Status)
	}
}

// Terminal reports whether the job reached a state that does not change.
func (j DrainJob) Terminal() bool {
	switch j.State() {
	case jobSuccess, jobFailed, jobCanceled:
		return true
	}
	return false
}

// masterError is a failed Mooncake master request. It never carries a full
// URL; only the operation name, HTTP status and the master's own error text.
type masterError struct {
	Op         string
	StatusCode int
	Code       string
	Message    string
	Err        error
}

func (e *masterError) Error() string {
	switch {
	case e.StatusCode != 0 && e.Message != "":
		return fmt.Sprintf("mooncake master %s: HTTP %d: %s", e.Op, e.StatusCode, e.Message)
	case e.StatusCode != 0:
		return fmt.Sprintf("mooncake master %s: HTTP %d", e.Op, e.StatusCode)
	case e.Message != "":
		return fmt.Sprintf("mooncake master %s: %s", e.Op, e.Message)
	case e.Err != nil:
		return fmt.Sprintf("mooncake master %s: %v", e.Op, e.Err)
	default:
		return "mooncake master " + e.Op + " failed"
	}
}

func (e *masterError) Unwrap() error { return e.Err }

func isMasterNotFound(err error) bool {
	var m *masterError
	return errors.As(err, &m) && m.StatusCode == http.StatusNotFound
}

func isMasterConflict(err error) bool {
	var m *masterError
	return errors.As(err, &m) && m.StatusCode == http.StatusConflict
}

// transient reports whether retrying the same request later can plausibly
// succeed. Network errors, request timeouts, 408, 425, 429 and 5xx are
// transient; other 4xx answers are the master's refusal.
func transient(err error) bool {
	var m *masterError
	if !errors.As(err, &m) {
		return true
	}
	if m.StatusCode == 0 {
		return true
	}
	code := m.StatusCode
	return code == http.StatusRequestTimeout || code == http.StatusTooEarly || code == http.StatusTooManyRequests || code >= 500
}

type masterClient struct {
	base *url.URL
	http *http.Client
}

func newMasterClient(base *url.URL, timeout time.Duration) *masterClient {
	return &masterClient{
		base: base,
		http: &http.Client{
			Timeout: timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}
}

func (c *masterClient) endpoint(route string, query url.Values) string {
	u := *c.base
	u.Path = strings.TrimRight(u.Path, "/") + route
	u.RawQuery = query.Encode()
	return u.String()
}

func (c *masterClient) do(ctx context.Context, method, route string, query url.Values, body, out any) error {
	op := method + " " + route
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			return &masterError{Op: op, Err: err}
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.endpoint(route, query), reader)
	if err != nil {
		return &masterError{Op: op, Err: err}
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return &masterError{Op: op, Err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return &masterError{Op: op, Err: err}
	}
	if len(raw) > maxResponseBytes {
		return &masterError{Op: op, Message: "response is too large"}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return decodeMasterError(op, resp.StatusCode, raw)
	}
	var envelope struct {
		Success      *bool  `json:"success"`
		ErrorCode    int    `json:"error_code"`
		ErrorMessage string `json:"error_message"`
	}
	if len(bytes.TrimSpace(raw)) > 0 {
		if err := json.Unmarshal(raw, &envelope); err != nil {
			return &masterError{Op: op, Message: "invalid JSON response", Err: err}
		}
	}
	if envelope.Success != nil && !*envelope.Success {
		return &masterError{Op: op, StatusCode: resp.StatusCode, Code: fmt.Sprint(envelope.ErrorCode), Message: errorText(envelope.ErrorMessage, envelope.ErrorCode)}
	}
	if out != nil {
		if len(bytes.TrimSpace(raw)) == 0 {
			return &masterError{Op: op, Message: "empty response"}
		}
		if err := json.Unmarshal(raw, out); err != nil {
			return &masterError{Op: op, Message: "invalid JSON response", Err: err}
		}
	}
	return nil
}

func decodeMasterError(op string, status int, raw []byte) error {
	var envelope struct {
		Success      *bool  `json:"success"`
		ErrorCode    int    `json:"error_code"`
		ErrorMessage string `json:"error_message"`
	}
	message := strings.TrimSpace(http.StatusText(status))
	code := ""
	if json.Unmarshal(raw, &envelope) == nil {
		if envelope.ErrorMessage != "" {
			message = envelope.ErrorMessage
		}
		if envelope.ErrorCode != 0 {
			code = fmt.Sprint(envelope.ErrorCode)
		}
	}
	return &masterError{Op: op, StatusCode: status, Code: code, Message: message}
}

func errorText(message string, code int) string {
	if message != "" {
		return message
	}
	if code != 0 {
		return fmt.Sprint(code)
	}
	return "request refused"
}

func (c *masterClient) Segments(ctx context.Context) ([]Segment, error) {
	var out struct {
		Total    int       `json:"total_segments"`
		Segments []Segment `json:"segments"`
	}
	if err := c.do(ctx, http.MethodGet, "/get_segments_detail", nil, nil, &out); err != nil {
		return nil, err
	}
	return out.Segments, nil
}

func (c *masterClient) SegmentStatus(ctx context.Context, segment string) (SegmentStatus, error) {
	var out SegmentStatus
	err := c.do(ctx, http.MethodGet, "/api/v1/segments/status", url.Values{"segment": {segment}}, nil, &out)
	return out, err
}

func (c *masterClient) SetSegmentStatus(ctx context.Context, segment, status string) (SegmentStatus, error) {
	if status != segmentOK && status != segmentDraining {
		return SegmentStatus{}, &masterError{Op: "SetSegmentStatus", Message: fmt.Sprintf("status %q is not OK or DRAINING", status)}
	}
	var out SegmentStatus
	body := map[string]string{"status": status}
	err := c.do(ctx, http.MethodPut, "/api/v1/segments/status", url.Values{"segment": {segment}}, body, &out)
	return out, err
}

func (c *masterClient) CreateDrainJob(ctx context.Context, in DrainJobRequest) (CreatedDrainJob, error) {
	var out CreatedDrainJob
	err := c.do(ctx, http.MethodPost, "/api/v1/drain_jobs", nil, in, &out)
	return out, err
}

func (c *masterClient) DrainJob(ctx context.Context, id string) (DrainJob, error) {
	var out DrainJob
	err := c.do(ctx, http.MethodGet, "/api/v1/drain_jobs/query", url.Values{"job_id": {id}}, nil, &out)
	return out, err
}

func (c *masterClient) CancelDrainJob(ctx context.Context, id string) (CanceledDrainJob, error) {
	var out CanceledDrainJob
	err := c.do(ctx, http.MethodPost, "/api/v1/drain_jobs/cancel", url.Values{"job_id": {id}}, nil, &out)
	return out, err
}
