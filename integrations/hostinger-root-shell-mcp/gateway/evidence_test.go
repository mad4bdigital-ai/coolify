package main

import (
	"strings"
	"testing"
)

func TestGatewayMetricProjection(t *testing.T) {
	m, err := readMetrics(strings.NewReader("process_start_time_seconds 42\nmcp_auth_rpc_batches_failed_total 3\nsecret_metric{token=\"private\"} 9\n"))
	if err != nil || len(m) != 2 || m["mcp_auth_rpc_batches_failed_total"] != 3 {
		t.Fatalf("unexpected projection: %v %v", m, err)
	}
	if _, err := readMetrics(strings.NewReader("process_start_time_seconds NaN\n")); err == nil {
		t.Fatal("invalid process identity accepted")
	}
}

func TestGatewayEvidenceReplacementAndBound(t *testing.T) {
	dir := t.TempDir()
	for i := 0; i < evidenceLimit+1; i++ {
		o := observation{ObservedAt: int64(i), Ready: true, MetricsOK: true,
			Metrics: map[string]float64{"process_start_time_seconds": float64(i+1)}}
		if err := saveObservation(dir, o); err != nil {
			t.Fatal(err)
		}
	}
	j, err := loadJournal(dir)
	if err != nil || len(j.Records) != evidenceLimit || j.Evicted != 1 {
		t.Fatalf("unexpected retained journal: %v", err)
	}
	if err := saveObservation(dir, j.Records[len(j.Records)-1]); err != nil {
		t.Fatal(err)
	}
	j, err = loadJournal(dir)
	if err != nil || j.Evicted != 1 {
		t.Fatal("duplicate observation changed ring")
	}
}
