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
	"github.com/adobe/prometheus-emcisilon-exporter/isiclient"
	"github.com/hpanike/goisilon"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/log"
)

// RuntimeConfig contains the connection and exporter options for a single target.
type RuntimeConfig struct {
	FQDN        string
	Port        string
	Username    string
	Site        string
	PasswordEnv string
	QuotaOnly   bool
	QuotaRetry  int64
}

// Quotas contains information needed for quota-only collections.
type Quotas struct {
	Count int64
	Retry int64
}

type metricDescs struct {
	StatsEngineCallDuration *prometheus.Desc
	StatsEngineCallFailure  *prometheus.Desc
	ExporterDurationDesc    *prometheus.Desc
	ScrapeSuccessDesc       *prometheus.Desc
	ScrapeDurationDesc      *prometheus.Desc
}

// Runtime holds the immutable collector execution context for a target cluster.
type Runtime struct {
	Config      RuntimeConfig
	Name        string
	Client      *goisilon.Client
	ConstLabels prometheus.Labels
	Quotas      Quotas
	MetricDescs metricDescs
}

// NewRuntime resolves the target cluster and returns the shared execution context.
func NewRuntime(config RuntimeConfig) (*Runtime, error) {
	log.Debugf("Creating connection to the cluster endpoint %s", config.FQDN)
	client, err := isiclient.NewIsilonClient(config.FQDN, config.Port, config.Username, config.PasswordEnv)
	if err != nil {
		log.Warn("Unabled to create connection to the Isilon cluster.")
		return nil, err
	}

	clusterName, err := isiclient.GetClusterName(client)
	if err != nil {
		log.Warnf("Unabled to obtain cluster name from isi config.")
		return nil, err
	}

	runtime := &Runtime{
		Config: config,
		Name:   clusterName,
		Client: client,
	}
	runtime.ConstLabels = createConstLabels(clusterName, config.Site)
	runtime.MetricDescs = newMetricDescs(runtime.ConstLabels)

	if config.QuotaOnly {
		summary, err := isiclient.GetQuotaSummary(client)
		if err != nil {
			log.Warn("Unabled to update quota summary information.")
			return nil, err
		}
		runtime.Quotas.Count = int64(summary.Count)
		runtime.Quotas.Retry = config.QuotaRetry
	}

	return runtime, nil
}

func createConstLabels(clusterName string, site string) prometheus.Labels {
	if site != "" {
		labels := prometheus.Labels{"cluster": clusterName, "site": site}
		log.Debugf("ConstLables are %v", labels)
		return labels
	}

	labels := prometheus.Labels{"cluster": clusterName}
	log.Debugf("ConstLables are %v", labels)
	return labels
}

func newMetricDescs(labels prometheus.Labels) metricDescs {
	return metricDescs{
		ScrapeDurationDesc: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "scrape", "collector_duration_seconds"),
			"isilon_exporter: Duration of a collector scrape,",
			[]string{"collector"}, labels,
		),
		ScrapeSuccessDesc: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "scrape", "collector_success"),
			"isilon_exporter: Whether a collector succeeded.",
			[]string{"collector"}, labels,
		),
		ExporterDurationDesc: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "exporter", "duration_seconds"),
			"Duration in seconds of the most recent background poll.",
			nil, labels,
		),
		StatsEngineCallFailure: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "stats_engine", "call_success"),
			"0 = Successful, 1 = Failure.  Represent the successful call or failure to the stats engine.",
			[]string{"stat_key"}, labels,
		),
		StatsEngineCallDuration: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, "stats_engine", "call_duration_seconds"),
			"Duration in seconds a call to the stats engine takes.",
			[]string{"stat_key"}, labels,
		),
	}
}
