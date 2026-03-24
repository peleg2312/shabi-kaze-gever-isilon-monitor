package collector

import (
	"testing"

	"github.com/adobe/prometheus-emcisilon-exporter/isiclient"
	"github.com/hpanike/goisilon"
	"github.com/prometheus/client_golang/prometheus"
)

func TestQuotaCollectorResetsResumeTokenBetweenUpdates(t *testing.T) {
	originalGetAll := getAllQuotasFn
	originalGetResume := getQuotasWithResumeFn
	defer func() {
		getAllQuotasFn = originalGetAll
		getQuotasWithResumeFn = originalGetResume
	}()

	runtime := newTestRuntime()
	collector, err := NewQuotaCollector(runtime)
	if err != nil {
		t.Fatalf("unexpected constructor error: %v", err)
	}
	qc := collector.(*quotaCollector)

	*typeFlag = "all"
	*exceededFlag = false

	resumeCalls := []string{}
	getAllQuotasFn = func(c *goisilon.Client, exceeded bool) (isiclient.IsiQuotas, error) {
		return isiclient.IsiQuotas{
			Quotas: []isiclient.IsiQuota{sampleQuota("first")},
			Resume: "token-1",
		}, nil
	}
	getQuotasWithResumeFn = func(c *goisilon.Client, resume string) (isiclient.IsiQuotas, error) {
		resumeCalls = append(resumeCalls, resume)
		return isiclient.IsiQuotas{
			Quotas: []isiclient.IsiQuota{sampleQuota("second")},
			Resume: "",
		}, nil
	}

	runUpdate := func() {
		registry := prometheus.NewRegistry()
		runner := &collectorRunner{name: "quota", collector: qc, runtime: runtime}
		if err := registry.Register(runner); err != nil {
			t.Fatalf("register failed: %v", err)
		}
		if _, err := registry.Gather(); err != nil {
			t.Fatalf("gather failed: %v", err)
		}
		if runner.err != nil {
			t.Fatalf("collector update failed: %v", runner.err)
		}
	}

	runUpdate()
	runUpdate()

	if len(resumeCalls) != 2 {
		t.Fatalf("expected resume path to be used once per update, got %d calls", len(resumeCalls))
	}
	for _, resume := range resumeCalls {
		if resume != "token-1" {
			t.Fatalf("expected fresh resume token, got %q", resume)
		}
	}
}

func sampleQuota(id string) isiclient.IsiQuota {
	return isiclient.IsiQuota{
		ID:               id,
		Path:             "/ifs/" + id,
		Type:             "directory",
		Container:        true,
		Enforced:         true,
		IncludeSnapshots: true,
		Usage: isiclient.IsiQuotaUsage{
			Inodes:   1,
			Logical:  2,
			Physical: 3,
		},
		Thresholds: isiclient.IsiQuotaThreshold{
			Advisory:             4,
			AdvisoryExceeded:     false,
			AdvisoryLastExceeded: float64(0),
			Hard:                 5,
			HardExceeded:         false,
			HardLastExceeded:     float64(0),
			Soft:                 6,
			SoftExceeded:         false,
			SoftGrace:            7,
			SoftLastExceeded:     float64(0),
		},
	}
}
