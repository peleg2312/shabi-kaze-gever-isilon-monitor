package collector

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/golang/protobuf/proto"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/log"
)

// PollingGatherer polls collectors in the background and serves cached metric families.
type PollingGatherer struct {
	runtime     *Runtime
	collectors  map[string]Collector
	pollInterval time.Duration

	cacheMu sync.RWMutex
	cache   map[string][]*dto.MetricFamily

	statusMu         sync.RWMutex
	cacheInitialized bool
	lastSuccess      time.Time
	lastPoll         time.Time
	lastPollDuration float64
	lastPollSuccess  float64
	lastError        string

	cacheInitializedDesc     *prometheus.Desc
	cacheLastSuccessDesc     *prometheus.Desc
	cacheAgeDesc             *prometheus.Desc
	lastPollSuccessDesc      *prometheus.Desc
	lastPollDurationDesc     *prometheus.Desc
}

// NewPollingGatherer constructs a background poller backed by cached collector results.
func NewPollingGatherer(runtime *Runtime, collectors map[string]Collector, pollInterval time.Duration) *PollingGatherer {
	return &PollingGatherer{
		runtime:      runtime,
		collectors:   collectors,
		pollInterval: pollInterval,
		cache:        make(map[string][]*dto.MetricFamily),
		cacheInitializedDesc: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "exporter", "cache_initialized"),
			"Whether the exporter has cached metrics from at least one successful background poll.",
			nil, runtime.ConstLabels,
		),
		cacheLastSuccessDesc: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "exporter", "cache_last_success_timestamp_seconds"),
			"Unix timestamp of the most recent successful cache refresh.",
			nil, runtime.ConstLabels,
		),
		cacheAgeDesc: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "exporter", "cache_age_seconds"),
			"Age in seconds of the cached metrics snapshot.",
			nil, runtime.ConstLabels,
		),
		lastPollSuccessDesc: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "exporter", "last_poll_success"),
			"Whether the most recent background poll completed without collector errors.",
			nil, runtime.ConstLabels,
		),
		lastPollDurationDesc: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "exporter", "last_poll_duration_seconds"),
			"Duration in seconds of the most recent background poll.",
			nil, runtime.ConstLabels,
		),
	}
}

// Start begins the background polling loop and performs an immediate asynchronous poll.
func (p *PollingGatherer) Start(ctx context.Context) {
	go func() {
		p.poll()
		ticker := time.NewTicker(p.pollInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				p.poll()
			}
		}
	}()
}

// Gather implements prometheus.Gatherer for the full cached snapshot.
func (p *PollingGatherer) Gather() ([]*dto.MetricFamily, error) {
	return p.gather(nil)
}

// GathererForFilters returns a gatherer that exposes only the selected cached collectors.
func (p *PollingGatherer) GathererForFilters(filters []string) (prometheus.Gatherer, error) {
	if err := p.validateFilters(filters); err != nil {
		return nil, err
	}
	return &filteredGatherer{
		parent:  p,
		filters: append([]string(nil), filters...),
	}, nil
}

func (p *PollingGatherer) validateFilters(filters []string) error {
	for _, filter := range filters {
		if _, exists := p.collectors[filter]; !exists {
			enabled, known := collectorState[filter]
			if !known {
				return fmt.Errorf("missing collector: %s", filter)
			}
			if !isCollectorEnabled(filter, enabled, p.runtime.Config.QuotaOnly) {
				return fmt.Errorf("disabled collector: %s", filter)
			}
			return fmt.Errorf("missing collector: %s", filter)
		}
	}
	return nil
}

func (p *PollingGatherer) gather(filters []string) ([]*dto.MetricFamily, error) {
	merged := make(map[string]*dto.MetricFamily)

	statusFamilies, err := p.statusMetricFamilies()
	if err != nil {
		return nil, err
	}
	mergeMetricFamilies(merged, statusFamilies)

	collectorNames := filters
	if len(collectorNames) == 0 {
		collectorNames = make([]string, 0, len(p.collectors))
		for name := range p.collectors {
			collectorNames = append(collectorNames, name)
		}
		sort.Strings(collectorNames)
	}

	p.cacheMu.RLock()
	for _, name := range collectorNames {
		mergeMetricFamilies(merged, p.cache[name])
	}
	p.cacheMu.RUnlock()

	families := make([]*dto.MetricFamily, 0, len(merged))
	for _, family := range merged {
		families = append(families, family)
	}
	sort.Slice(families, func(i, j int) bool {
		return families[i].GetName() < families[j].GetName()
	})
	return families, nil
}

func (p *PollingGatherer) statusMetricFamilies() ([]*dto.MetricFamily, error) {
	registry := prometheus.NewRegistry()
	if err := registry.Register(&statusCollector{poller: p}); err != nil {
		return nil, err
	}
	return registry.Gather()
}

func (p *PollingGatherer) poll() {
	begin := time.Now()
	type result struct {
		name     string
		families []*dto.MetricFamily
		err      error
	}

	results := make(chan result, len(p.collectors))
	var wg sync.WaitGroup
	wg.Add(len(p.collectors))

	for name, collector := range p.collectors {
		go func(name string, collector Collector) {
			defer wg.Done()
			families, err := p.collectCollector(name, collector)
			results <- result{name: name, families: families, err: err}
		}(name, collector)
	}

	wg.Wait()
	close(results)

	successCount := 0
	failedCount := 0

	p.cacheMu.Lock()
	for result := range results {
		if result.err != nil {
			failedCount++
			log.Warnf("Background poll failed for collector %s: %s", result.name, result.err)
			continue
		}
		successCount++
		p.cache[result.name] = cloneMetricFamilies(result.families)
	}
	p.cacheMu.Unlock()

	duration := time.Since(begin).Seconds()
	now := time.Now()

	p.statusMu.Lock()
	p.lastPoll = now
	p.lastPollDuration = duration
	p.lastPollSuccess = 1
	p.lastError = ""
	if failedCount > 0 {
		p.lastPollSuccess = 0
		p.lastError = fmt.Sprintf("%d collector(s) failed", failedCount)
	}
	if successCount > 0 {
		p.cacheInitialized = true
		p.lastSuccess = now
	}
	p.statusMu.Unlock()

	log.Debugf("Background poll finished in %fs with %d successes and %d failures", duration, successCount, failedCount)
}

func (p *PollingGatherer) collectCollector(name string, collector Collector) ([]*dto.MetricFamily, error) {
	runner := &collectorRunner{
		name:      name,
		collector: collector,
		runtime:   p.runtime,
	}
	registry := prometheus.NewRegistry()
	if err := registry.Register(runner); err != nil {
		return nil, err
	}
	families, err := registry.Gather()
	if runner.err != nil {
		return nil, runner.err
	}
	if err != nil {
		return nil, err
	}
	return families, nil
}

type filteredGatherer struct {
	parent  *PollingGatherer
	filters []string
}

func (g *filteredGatherer) Gather() ([]*dto.MetricFamily, error) {
	return g.parent.gather(g.filters)
}

type statusCollector struct {
	poller *PollingGatherer
}

func (c *statusCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.poller.cacheInitializedDesc
	ch <- c.poller.cacheLastSuccessDesc
	ch <- c.poller.cacheAgeDesc
	ch <- c.poller.lastPollSuccessDesc
	ch <- c.poller.lastPollDurationDesc
	ch <- c.poller.runtime.MetricDescs.ExporterDurationDesc
}

func (c *statusCollector) Collect(ch chan<- prometheus.Metric) {
	c.poller.statusMu.RLock()
	initialized := c.poller.cacheInitialized
	lastSuccess := c.poller.lastSuccess
	lastPollSuccess := c.poller.lastPollSuccess
	lastPollDuration := c.poller.lastPollDuration
	c.poller.statusMu.RUnlock()

	var initializedValue float64
	if initialized {
		initializedValue = 1
	}

	var lastSuccessUnix float64
	var cacheAge float64
	if !lastSuccess.IsZero() {
		lastSuccessUnix = float64(lastSuccess.Unix())
		cacheAge = time.Since(lastSuccess).Seconds()
	}

	ch <- prometheus.MustNewConstMetric(c.poller.cacheInitializedDesc, prometheus.GaugeValue, initializedValue)
	ch <- prometheus.MustNewConstMetric(c.poller.cacheLastSuccessDesc, prometheus.GaugeValue, lastSuccessUnix)
	ch <- prometheus.MustNewConstMetric(c.poller.cacheAgeDesc, prometheus.GaugeValue, cacheAge)
	ch <- prometheus.MustNewConstMetric(c.poller.lastPollSuccessDesc, prometheus.GaugeValue, lastPollSuccess)
	ch <- prometheus.MustNewConstMetric(c.poller.lastPollDurationDesc, prometheus.GaugeValue, lastPollDuration)
	ch <- prometheus.MustNewConstMetric(c.poller.runtime.MetricDescs.ExporterDurationDesc, prometheus.GaugeValue, lastPollDuration)
}

func mergeMetricFamilies(dst map[string]*dto.MetricFamily, families []*dto.MetricFamily) {
	for _, family := range families {
		if family == nil {
			continue
		}

		name := family.GetName()
		if existing, ok := dst[name]; ok {
			existing.Metric = append(existing.Metric, cloneMetrics(family.Metric)...)
			continue
		}

		dst[name] = cloneMetricFamily(family)
	}
}

func cloneMetricFamilies(families []*dto.MetricFamily) []*dto.MetricFamily {
	out := make([]*dto.MetricFamily, 0, len(families))
	for _, family := range families {
		out = append(out, cloneMetricFamily(family))
	}
	return out
}

func cloneMetricFamily(family *dto.MetricFamily) *dto.MetricFamily {
	if family == nil {
		return nil
	}
	return proto.Clone(family).(*dto.MetricFamily)
}

func cloneMetrics(metrics []*dto.Metric) []*dto.Metric {
	out := make([]*dto.Metric, 0, len(metrics))
	for _, metric := range metrics {
		out = append(out, proto.Clone(metric).(*dto.Metric))
	}
	return out
}
