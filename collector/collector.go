/*
Copyright 2018 Adobe
All Rights Reserved.

NOTICE: Adobe permits you to use, modify, and distribute this file in
accordance with the terms of the Adobe license agreement accompanying
it. If you have received this file from a source other than Adobe,
then your use, modification, or distribution of it requires the prior
written permission of Adobe.
*/

package collector

import (
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/log"
	"gopkg.in/alecthomas/kingpin.v2"
)

// Defined top level common namespace that all metrics use.
const (
	defaultEnabled  = true
	defaultDisabled = false
	namespace       = "isilon"
)

type collectorFactory func(*Runtime) (Collector, error)

var (
	factories      = make(map[string]collectorFactory)
	collectorState = make(map[string]*bool)
)

func registerCollector(collector string, isDefaultEnabled bool, factory collectorFactory) {
	var helpDefaultState string
	if isDefaultEnabled {
		helpDefaultState = "enabled"
	} else {
		helpDefaultState = "disabled"
	}

	flagName := fmt.Sprintf("collector.%s", collector)
	flagHelp := fmt.Sprintf("Enable the %s collector (default: %s).", collector, helpDefaultState)
	defaultValue := fmt.Sprintf("%v", isDefaultEnabled)

	flag := kingpin.Flag(flagName, flagHelp).Default(defaultValue).Bool()
	collectorState[collector] = flag

	factories[collector] = factory
}

// Collector is the interface a collector has to implement.
type Collector interface {
	// Get new metrics and expose them via prometheus registry.
	Update(ch chan<- prometheus.Metric) error
}

// EnabledCollectorNames returns the enabled collector set for the current flags/runtime.
func EnabledCollectorNames(quotaOnly bool) []string {
	var names []string
	for key, enabled := range collectorState {
		if isCollectorEnabled(key, enabled, quotaOnly) {
			names = append(names, key)
		}
	}
	return names
}

// NewCollectors creates the configured collector set for a runtime context.
func NewCollectors(runtime *Runtime, filters ...string) (map[string]Collector, error) {
	selected := make(map[string]bool, len(filters))
	for _, filter := range filters {
		enabled, exists := collectorState[filter]
		if !exists {
			return nil, fmt.Errorf("missing collector: %s", filter)
		}
		if !isCollectorEnabled(filter, enabled, runtime.Config.QuotaOnly) {
			return nil, fmt.Errorf("disabled collector: %s", filter)
		}
		selected[filter] = true
	}

	collectors := make(map[string]Collector)
	for key, enabled := range collectorState {
		if !isCollectorEnabled(key, enabled, runtime.Config.QuotaOnly) {
			continue
		}
		if len(selected) > 0 && !selected[key] {
			continue
		}

		collector, err := factories[key](runtime)
		if err != nil {
			return nil, err
		}
		collectors[key] = collector
	}
	return collectors, nil
}

func isCollectorEnabled(name string, enabled *bool, quotaOnly bool) bool {
	if quotaOnly {
		return name == "quota"
	}
	return enabled != nil && *enabled
}

type collectorRunner struct {
	name      string
	collector Collector
	runtime   *Runtime
	err       error
}

func (r *collectorRunner) Describe(ch chan<- *prometheus.Desc) {}

func (r *collectorRunner) Collect(ch chan<- prometheus.Metric) {
	r.err = executeCollector(r.name, r.collector, r.runtime, ch)
}

func executeCollector(name string, c Collector, runtime *Runtime, ch chan<- prometheus.Metric) error {
	begin := time.Now()
	err := c.Update(ch)
	duration := time.Since(begin)
	var success float64

	if err != nil {
		log.Errorf("ERROR: %s collector failed after %fs: %s", name, duration.Seconds(), err)
		success = 0
	} else {
		log.Debugf("OK: %s collector succeeded after %fs.", name, duration.Seconds())
		success = 1
	}
	ch <- prometheus.MustNewConstMetric(runtime.MetricDescs.ScrapeDurationDesc, prometheus.GaugeValue, duration.Seconds(), name)
	ch <- prometheus.MustNewConstMetric(runtime.MetricDescs.ScrapeSuccessDesc, prometheus.GaugeValue, success, name)
	return err
}
