package collector

import (
	"strings"
	"testing"

	"gpuworks.ai/gpuworks/internal/engines"
	"gpuworks.ai/gpuworks/internal/inferencemetrics"
	"gpuworks.ai/gpuworks/internal/proto"
)

// vllmObserved is an instance the server resolved vLLM's shared rules for.
func vllmObserved(uuid string) RunningInstance {
	var rules []proto.MetricRule
	for _, rule := range inferencemetrics.EngineRules(engines.VLLM) {
		definition, _ := inferencemetrics.Lookup(rule.Metric)
		rules = append(rules, proto.MetricRule{Source: rule.Source, Series: definition.Series(), Scale: rule.Scale})
	}
	return RunningInstance{UUID: uuid, DeploymentID: 7, Engine: engines.VLLM, Observation: &proto.InstanceObservation{MetricRules: rules}}
}

// A multi-stage vLLM-Omni exposition repeats every vllm:* family per stage
// (stage="0|1|2", replica="n"). Only stage 0 - the pipeline's language model -
// feeds the platform series; the talker/vocoder stages would mix their units
// into the same counters. Lines without the label (a single-stage vLLM) are
// unchanged.
func TestVLLMOmniMetricsReadOnlyTheFirstStage(t *testing.T) {
	body := `vllm:num_requests_running{stage="0",replica="0"} 3
vllm:num_requests_running{stage="1",replica="0"} 9
vllm:num_requests_running{stage="2",replica="0"} 5
vllm:request_success_total{stage="0",replica="0",finished_reason="stop"} 10
vllm:request_success_total{stage="1",replica="0",finished_reason="stop"} 40
vllm:request_success_total{stage="2",replica="0",finished_reason="stop"} 20
vllm:time_to_first_token_seconds_bucket{stage="0",replica="0",le="0.5"} 4
vllm:time_to_first_token_seconds_bucket{stage="1",replica="0",le="0.5"} 40
vllm:time_to_first_token_seconds_sum{stage="0",replica="0"} 1.5
vllm:time_to_first_token_seconds_sum{stage="1",replica="0"} 15
vllm:time_to_first_token_seconds_count{stage="0",replica="0"} 4
vllm:time_to_first_token_seconds_count{stage="1",replica="0"} 40
`
	in := vllmObserved("omni-1")
	samples := parsePrometheus(strings.NewReader(body), in, "node-1", 1, nil, nil)
	got := sampleIndex(samples)
	if s := got["gpuworks_infer_requests_running"]; s.Value != 3 {
		t.Errorf("running = %v, want stage 0's 3", s.Value)
	}
	if s := got["gpuworks_infer_requests_success_total"]; s.Value != 10 {
		t.Errorf("success = %v, want stage 0's 10", s.Value)
	}
	ttft := got["gpuworks_infer_ttft_seconds_count"]
	if ttft.Value != 4 {
		t.Errorf("ttft count = %v, want stage 0's 4", ttft.Value)
	}
}

func TestVLLMUnlabelledLinesAreUnchanged(t *testing.T) {
	body := "vllm:num_requests_running 3\nvllm:request_success_total 11\n"
	in := vllmObserved("v-1")
	samples := parsePrometheus(strings.NewReader(body), in, "node-1", 1, nil, nil)
	got := sampleIndex(samples)
	if s := got["gpuworks_infer_requests_running"]; s.Value != 3 {
		t.Errorf("running = %v, want 3", s.Value)
	}
	if s := got["gpuworks_infer_requests_success_total"]; s.Value != 11 {
		t.Errorf("success = %v, want 11", s.Value)
	}
}
