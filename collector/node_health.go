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

	"github.com/adobe/prometheus-emcisilon-exporter/isiclient"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/log"
)

type nodeHealthCollector struct {
	runtime                 *Runtime
	nodeNvramBatteryStatus *prometheus.Desc
	nodeProcessCount       *prometheus.Desc
	nodeFilesOpen          *prometheus.Desc
	nodeDiskUnhealthyCount *prometheus.Desc
	nodeHealth             *prometheus.Desc
	nodeDiskCount          *prometheus.Desc
	nodeBootTime           *prometheus.Desc
	nodeUptime             *prometheus.Desc
}

func init() {
	registerCollector("node_health", defaultEnabled, NewNodeHealthCollector)
}

//NewNodeHealthCollector returns a new Collector exposing node health information.
func NewNodeHealthCollector(runtime *Runtime) (Collector, error) {
	return &nodeHealthCollector{
		runtime: runtime,
		nodeProcessCount: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, nodeCollectorSubsystem, "process_count"),
			"Number of processess on the node.",
			[]string{"node"}, runtime.ConstLabels,
		),
		nodeNvramBatteryStatus: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, nodeCollectorSubsystem, "nvram_battery_status"),
			"Combined charge status for all batteries. 0 = Not available, 1 = Good, 2 = Caution, 3 = Error.",
			[]string{"node"}, runtime.ConstLabels,
		),
		nodeFilesOpen: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, nodeCollectorSubsystem, "open_files"),
			"Number of open files on the node.",
			[]string{"node"}, runtime.ConstLabels,
		),
		nodeDiskUnhealthyCount: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, nodeCollectorSubsystem, "disk_unhealthy_count"),
			"Number of unhealthy disk per node as an int.",
			[]string{"node"}, runtime.ConstLabels,
		),
		nodeHealth: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, nodeCollectorSubsystem, "health"),
			"Current health of a node from the view of the onefs cluster.",
			[]string{"node"}, runtime.ConstLabels,
		),
		nodeDiskCount: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, nodeCollectorSubsystem, "disk_count"),
			"Number of disk per node as seen by the onefs system.",
			[]string{"node"}, runtime.ConstLabels,
		),
		nodeBootTime: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, nodeCollectorSubsystem, "boottime"),
			"Unix timestamp of when a load booted.",
			[]string{"node"}, runtime.ConstLabels,
		),
		nodeUptime: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, nodeCollectorSubsystem, "uptime"),
			"Current uptime of a node in seconds.",
			[]string{"node"}, runtime.ConstLabels,
		),
	}, nil
}

func (c *nodeHealthCollector) Update(ch chan<- prometheus.Metric) error {
	keyMap := make(map[*prometheus.Desc]string)

	keyMap[c.nodeNvramBatteryStatus] = "node.nvram.charge.status"
	keyMap[c.nodeDiskUnhealthyCount] = "node.disk.unhealthy.count"
	keyMap[c.nodeHealth] = "node.health"
	keyMap[c.nodeDiskCount] = "node.disk.count"
	keyMap[c.nodeBootTime] = "node.boottime"
	keyMap[c.nodeUptime] = "node.uptime"
	keyMap[c.nodeFilesOpen] = "node.open.files"
	keyMap[c.nodeProcessCount] = "node.process.count"

	for promStat, statKey := range keyMap {
		begin := time.Now()
		resp, err := isiclient.QueryStatsEngineSingleVal(c.runtime.Client, statKey)
		duration := time.Since(begin)
		ch <- prometheus.MustNewConstMetric(c.runtime.MetricDescs.StatsEngineCallDuration, prometheus.GaugeValue, duration.Seconds(), statKey)
		if err != nil {
			log.Warnf("Error attempting to query stats engine with key %s: %s", statKey, err)
			ch <- prometheus.MustNewConstMetric(c.runtime.MetricDescs.StatsEngineCallFailure, prometheus.GaugeValue, 1, statKey)
		} else {
			ch <- prometheus.MustNewConstMetric(c.runtime.MetricDescs.StatsEngineCallFailure, prometheus.GaugeValue, 0, statKey)
			for _, stat := range resp.Stats {
				node := fmt.Sprintf("%v", stat.Devid)
				ch <- prometheus.MustNewConstMetric(promStat, prometheus.GaugeValue, stat.Value, node)
			}
		}
	}
	return nil
}
