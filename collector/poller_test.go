package collector

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/client_golang/prometheus"
)

type fakeCollector struct {
	calls  int32
	update func(ch chan<- prometheus.Metric) error
}

func (f *fakeCollector) Update(ch chan<- prometheus.Metric) error {
	atomic.AddInt32(&f.calls, 1)
	return f.update(ch)
}

func newTestRuntime() *Runtime {
	labels := prometheus.Labels{"cluster": "test-cluster"}
	return &Runtime{
		Config:      RuntimeConfig{},
		Name:        "test-cluster",
		ConstLabels: labels,
		MetricDescs: newMetricDescs(labels),
	}
}

func testMetricDesc(name string) *prometheus.Desc {
	return prometheus.NewDesc(name, "test metric", nil, nil)
}

func gatherFamilyMap(t *testing.T, gatherer prometheus.Gatherer) map[string]*dto.MetricFamily {
	t.Helper()

	families, err := gatherer.Gather()
	if err != nil {
		t.Fatalf("gather failed: %v", err)
	}

	out := make(map[string]*dto.MetricFamily, len(families))
	for _, family := range families {
		out[family.GetName()] = family
	}
	return out
}

func gaugeValue(t *testing.T, family *dto.MetricFamily) float64 {
	t.Helper()
	if family == nil || len(family.Metric) == 0 || family.Metric[0].Gauge == nil {
		t.Fatalf("missing gauge metric")
	}
	return family.Metric[0].Gauge.GetValue()
}

func TestPollingGathererSupportsCachedFiltering(t *testing.T) {
	runtime := newTestRuntime()
	alphaDesc := testMetricDesc("isilon_test_alpha")
	betaDesc := testMetricDesc("isilon_test_beta")

	poller := NewPollingGatherer(runtime, map[string]Collector{
		"alpha": &fakeCollector{update: func(ch chan<- prometheus.Metric) error {
			ch <- prometheus.MustNewConstMetric(alphaDesc, prometheus.GaugeValue, 1)
			return nil
		}},
		"beta": &fakeCollector{update: func(ch chan<- prometheus.Metric) error {
			ch <- prometheus.MustNewConstMetric(betaDesc, prometheus.GaugeValue, 2)
			return nil
		}},
	}, time.Minute)

	poller.poll()

	allFamilies := gatherFamilyMap(t, poller)
	if _, ok := allFamilies["isilon_test_alpha"]; !ok {
		t.Fatalf("expected alpha metric in full gather")
	}
	if _, ok := allFamilies["isilon_test_beta"]; !ok {
		t.Fatalf("expected beta metric in full gather")
	}
	if _, ok := allFamilies["isilon_exporter_cache_initialized"]; !ok {
		t.Fatalf("expected cache status metrics in full gather")
	}

	filtered, err := poller.GathererForFilters([]string{"alpha"})
	if err != nil {
		t.Fatalf("unexpected filter error: %v", err)
	}
	filteredFamilies := gatherFamilyMap(t, filtered)
	if _, ok := filteredFamilies["isilon_test_alpha"]; !ok {
		t.Fatalf("expected alpha metric in filtered gather")
	}
	if _, ok := filteredFamilies["isilon_test_beta"]; ok {
		t.Fatalf("did not expect beta metric in filtered gather")
	}
	if _, ok := filteredFamilies["isilon_exporter_cache_initialized"]; !ok {
		t.Fatalf("expected cache status metrics in filtered gather")
	}

	if _, err := poller.GathererForFilters([]string{"missing"}); err == nil {
		t.Fatalf("expected invalid collector filter to fail")
	}
	if _, err := poller.GathererForFilters([]string{"quota"}); err == nil {
		t.Fatalf("expected disabled collector filter to fail")
	}
}

func TestPollingGathererKeepsOnlyStatusMetricsBeforeFirstSuccess(t *testing.T) {
	runtime := newTestRuntime()
	poller := NewPollingGatherer(runtime, map[string]Collector{
		"alpha": &fakeCollector{update: func(ch chan<- prometheus.Metric) error {
			return errors.New("boom")
		}},
	}, time.Minute)

	poller.poll()

	families := gatherFamilyMap(t, poller)
	if _, ok := families["isilon_test_alpha"]; ok {
		t.Fatalf("did not expect cached collector metrics after failed first poll")
	}
	if got := gaugeValue(t, families["isilon_exporter_cache_initialized"]); got != 0 {
		t.Fatalf("expected cache to be uninitialized, got %v", got)
	}
	if got := gaugeValue(t, families["isilon_exporter_last_poll_success"]); got != 0 {
		t.Fatalf("expected last poll success to be 0, got %v", got)
	}
}

func TestPollingGathererPreservesLastSuccessfulCacheOnFailure(t *testing.T) {
	runtime := newTestRuntime()
	desc := testMetricDesc("isilon_test_alpha")
	value := 1.0
	fail := false

	poller := NewPollingGatherer(runtime, map[string]Collector{
		"alpha": &fakeCollector{update: func(ch chan<- prometheus.Metric) error {
			ch <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, value)
			if fail {
				return errors.New("boom")
			}
			return nil
		}},
	}, time.Minute)

	poller.poll()
	fail = true
	value = 2
	poller.poll()

	families := gatherFamilyMap(t, poller)
	if got := gaugeValue(t, families["isilon_test_alpha"]); got != 1 {
		t.Fatalf("expected stale cached value to be preserved, got %v", got)
	}
	if got := gaugeValue(t, families["isilon_exporter_last_poll_success"]); got != 0 {
		t.Fatalf("expected failed poll state, got %v", got)
	}
}

func TestPollingGathererPreservesFailedCollectorAndUpdatesSuccessfulCollector(t *testing.T) {
	runtime := newTestRuntime()
	alphaValue := 1.0
	betaValue := 1.0
	alphaFail := false

	poller := NewPollingGatherer(runtime, map[string]Collector{
		"alpha": &fakeCollector{update: func(ch chan<- prometheus.Metric) error {
			ch <- prometheus.MustNewConstMetric(testMetricDesc("isilon_test_alpha"), prometheus.GaugeValue, alphaValue)
			if alphaFail {
				return errors.New("boom")
			}
			return nil
		}},
		"beta": &fakeCollector{update: func(ch chan<- prometheus.Metric) error {
			ch <- prometheus.MustNewConstMetric(testMetricDesc("isilon_test_beta"), prometheus.GaugeValue, betaValue)
			return nil
		}},
	}, time.Minute)

	poller.poll()

	alphaValue = 2
	betaValue = 3
	alphaFail = true
	poller.poll()

	families := gatherFamilyMap(t, poller)
	if got := gaugeValue(t, families["isilon_test_alpha"]); got != 1 {
		t.Fatalf("expected alpha collector to keep stale cache, got %v", got)
	}
	if got := gaugeValue(t, families["isilon_test_beta"]); got != 3 {
		t.Fatalf("expected beta collector to refresh, got %v", got)
	}
}
