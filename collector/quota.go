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
	"errors"
	"fmt"
	"time"

	"github.com/adobe/prometheus-emcisilon-exporter/isiclient"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/log"
	"gopkg.in/alecthomas/kingpin.v2"
)

type quotaCollector struct {
	runtime                            *Runtime
	quotaIterationCollectionTime       *prometheus.Desc
	quotaContainer                     *prometheus.Desc
	quotaEnforced                      *prometheus.Desc
	quotaIncludeSnapshots              *prometheus.Desc
	quotaUsageLogical                  *prometheus.Desc
	quotaUsageInodes                   *prometheus.Desc
	quotaUsagePhysical                 *prometheus.Desc
	quotaThresholdAdvisory             *prometheus.Desc
	quotaThresholdAdvisoryExceeded     *prometheus.Desc
	quotaThresholdAdvisoryLastExceeded *prometheus.Desc
	quotaThresholdHard                 *prometheus.Desc
	quotaThresholdHardExceeded         *prometheus.Desc
	quotaThresholdHardLastExceeded     *prometheus.Desc
	quotaThresholdSoft                 *prometheus.Desc
	quotaThresholdSoftGrace            *prometheus.Desc
	quotaThresholdSoftExceeded         *prometheus.Desc
	quotaThresholdSoftLastExceeded     *prometheus.Desc
	quotaCollectedNumber               *prometheus.Desc
}

var (
	typeFlag     *string
	exceededFlag *bool
	getQuotasWithResumeFn = isiclient.GetQuotasWithResume
	getQuotasOfTypeFn     = isiclient.GetQuotasOfType
	getAllQuotasFn        = isiclient.GetAllQuotas
)

func init() {
	registerCollector("quota", defaultDisabled, NewQuotaCollector)

	//Quota type flag.
	typeFlagName := "collector.quota.type"
	typeFlagHelp := "Quota type to collect stats for (default: all). One of type (directory, user, group, default-user, default-group, all)"
	typeFlag = kingpin.Flag(typeFlagName, typeFlagHelp).Default("all").String()

	//Quota exceeded flag.
	exceededFlagName := "collector.quota.exceeded"
	exceededFlagHelp := "Only turn quotas that have exceeded one of more thresholds (default: false). Boolean of type (false, true)."
	exceededFlag = kingpin.Flag(exceededFlagName, exceededFlagHelp).Default("false").Bool()
}

//NewQuotaCollector returns a new Collector exposing node health information.
func NewQuotaCollector(runtime *Runtime) (Collector, error) {
	return &quotaCollector{
		runtime: runtime,
		quotaIterationCollectionTime: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "api_collection_duration"),
			"Returns the amount of time it took to collect an iteration of quotas from the api.",
			[]string{"iteration"}, runtime.ConstLabels,
		),
		quotaContainer: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "container"),
			"1 if quota is a container quota, 0 if not.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaEnforced: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "enforced"),
			"1 if quota is enforced, 2 if quota is an advisory quota.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaIncludeSnapshots: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "include_snapshots"),
			"1 if quota includes snapshots in usage, 0 if not.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaUsageLogical: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "usage_logical"),
			"Apparent bytes used by governed data.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaUsageInodes: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "usage_inodes"),
			"Number of inodes (filesystem entities) used by governed data.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaUsagePhysical: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "usage_physical"),
			"Bytes used for governed data and filesystem overhead.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaThresholdAdvisory: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "threshold_advisory"),
			"Usage bytes at which notifications will be sent but writes will not be denied.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaThresholdAdvisoryExceeded: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "threshold_advisory_exceeded"),
			"1 if the advisory threshold has been hit.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaThresholdAdvisoryLastExceeded: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "threshold_advisory_last_exceeded"),
			"Timestamp of when threshold was last exceeded.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaThresholdSoft: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "threshold_soft"),
			"Usage bytes at which notifications will be sent and soft grace time will be started.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaThresholdSoftExceeded: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "threshold_soft_exceeded"),
			"1 if the soft threshold has been hit.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaThresholdSoftGrace: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "threshold_soft_grace"),
			"Time in seconds after which the soft threshold has been hit before writes will be denied.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaThresholdSoftLastExceeded: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "threshold_soft_last_exceeded"),
			"Timestamp of when threshold was last exceeded.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaThresholdHard: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "threshold_hard"),
			"Usage bytes at which further writes will be denied.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaThresholdHardExceeded: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "threshold_hard_exceeded"),
			"True if the hard threshold has been hit.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaThresholdHardLastExceeded: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "threshold_hard_last_exceeded"),
			"Timestamp of when threshold was last exceeded.",
			[]string{"id", "path", "name", "type"}, runtime.ConstLabels,
		),
		quotaCollectedNumber: prometheus.NewDesc(
			prometheus.BuildFQName(namespace, quotaCollectorSubsystem, "collected_total"),
			"Number of quotas collected by the quota collector.",
			[]string{"attempt"}, runtime.ConstLabels,
		),
	}, nil
}

func (c *quotaCollector) Update(ch chan<- prometheus.Metric) error {
	log.Debugf("Collecting quota type(s): %s", *typeFlag)
	log.Debugf("Collected only exceeded quotas: %v", *exceededFlag)

	var attempt int64
	for {
		attempt++
		collectedCount, err := c.collectAttempt(ch)
		ch <- prometheus.MustNewConstMetric(c.quotaCollectedNumber, prometheus.GaugeValue, float64(collectedCount), fmt.Sprintf("%d", attempt))

		if !c.runtime.Config.QuotaOnly {
			log.Debugf("Collected %v quotas.", collectedCount)
			return err
		}

		retryNeeded := ((collectedCount != c.runtime.Quotas.Count) && (!*exceededFlag) && (*typeFlag == "all")) ||
			((collectedCount == 0) && (c.runtime.Quotas.Count > 0))
		if !retryNeeded {
			log.Infof("Collected %v quotas of a total of %v", collectedCount, c.runtime.Quotas.Count)
			return err
		}

		log.Warnf("Collected %v quotas of a total of %v", collectedCount, c.runtime.Quotas.Count)
		if attempt > c.runtime.Quotas.Retry {
			mesg := fmt.Sprintf("eexceded retry attempts to collect quota information: attempt %v/%v", attempt, c.runtime.Quotas.Count)
			return errors.New(mesg)
		}
		log.Infof("Recursive quota collection attempt number %v", attempt+1)
	}
}

func (c *quotaCollector) collectAttempt(ch chan<- prometheus.Metric) (int64, error) {
	var (
		collectedCount int64
		collectNumber  int
		err            error
		quotas         isiclient.IsiQuotas
		resumeToken    = "unset"
	)

	for resumeToken != "" {
		collectNumber++
		begin := time.Now()

		quotas, err = c.getQuotas(resumeToken)
		if err != nil {
			log.Warnf("Unable to collect quotas for type: %s", *typeFlag)
		}

		duration := time.Since(begin)
		resumeToken = quotas.Resume
		collectedCount += int64(len(quotas.Quotas))
		ch <- prometheus.MustNewConstMetric(c.quotaIterationCollectionTime, prometheus.GaugeValue, duration.Seconds(), fmt.Sprintf("%v", collectNumber))

		for _, quota := range quotas.Quotas {
			var (
				name string
				nerr error
			)
			if quota.Type != "directory" {
				name, nerr = c.getQuotaUserName(quota)
				if nerr != nil {
					log.Infof("Unabled to get a name for quota: %s", nerr)
				}
			} else {
				name = quota.Path
			}

			nerr = c.updateMetaData(ch, quota, name)
			if nerr != nil {
				log.Warnf("Unable to update meta data forquota: %s", name)
			}

			nerr = c.updateUsage(ch, quota, name)
			if nerr != nil {
				log.Warnf("Unable to update usage for quota: %s", name)
			}

			nerr = c.updateThresholds(ch, quota, name)
			if nerr != nil {
				log.Warnf("Unable to update usage for quota: %s", name)
			}
		}
	}

	return collectedCount, err
}

func (c *quotaCollector) getQuotas(resumeToken string) (isiclient.IsiQuotas, error) {
	//Check to see what type of quota is being collected.
	var collectErr error
	var quotas isiclient.IsiQuotas
	if resumeToken != "" && resumeToken != "unset" {
		quotas, collectErr = getQuotasWithResumeFn(c.runtime.Client, resumeToken)
	} else {
		switch *typeFlag {
		case "directory":
			quotas, collectErr = getQuotasOfTypeFn(c.runtime.Client, *exceededFlag, *typeFlag)
		case "user":
			quotas, collectErr = getQuotasOfTypeFn(c.runtime.Client, *exceededFlag, *typeFlag)
		case "group":
			quotas, collectErr = getQuotasOfTypeFn(c.runtime.Client, *exceededFlag, *typeFlag)
		case "default-user":
			quotas, collectErr = getQuotasOfTypeFn(c.runtime.Client, *exceededFlag, *typeFlag)
		case "default-group":
			quotas, collectErr = getQuotasOfTypeFn(c.runtime.Client, *exceededFlag, *typeFlag)
		case "all":
			quotas, collectErr = getAllQuotasFn(c.runtime.Client, *exceededFlag)
		default:
			mesg := fmt.Sprintf("Unknown quota type: %s", *typeFlag)
			collectErr = errors.New(mesg)
			return quotas, collectErr
		}
	}

	return quotas, collectErr
}

func (c *quotaCollector) getQuotaUserName(q isiclient.IsiQuota) (string, error) {
	var (
		name string
	)

	//Try and unmarshal the persona interface.
	if q.Persona != nil {
		per, ok := q.Persona.(map[string]interface{})
		if !ok {
			err := errors.New("unable to unmarshal the persona interface{}")
			return "", err
		}
		val, ok := per["name"]
		if !ok {
			name = q.Path
		} else {
			name = val.(string)
		}
	} else {
		log.Debugf("Persona is nil: %v", q.Path)
		name = q.Path
	}
	return name, nil
}

func (c *quotaCollector) updateMetaData(ch chan<- prometheus.Metric, q isiclient.IsiQuota, n string) error {
	var (
		container       float64
		enforced        float64
		includeSnapshot float64
	)
	//Gather if quota is a container quota
	if q.Container {
		container = 1
	} else {
		container = 0
	}
	ch <- prometheus.MustNewConstMetric(c.quotaContainer, prometheus.GaugeValue, container, q.ID, q.Path, n, q.Type)

	//Gather enforcement status
	if q.Enforced {
		enforced = 1
	} else {
		enforced = 0
	}
	ch <- prometheus.MustNewConstMetric(c.quotaEnforced, prometheus.GaugeValue, enforced, q.ID, q.Path, n, q.Type)

	//Gather include_snapshots
	if q.IncludeSnapshots {
		includeSnapshot = 1
	} else {
		includeSnapshot = 0
	}
	ch <- prometheus.MustNewConstMetric(c.quotaIncludeSnapshots, prometheus.GaugeValue, includeSnapshot, q.ID, q.Path, n, q.Type)

	return nil
}

func (c *quotaCollector) updateUsage(ch chan<- prometheus.Metric, q isiclient.IsiQuota, n string) error {
	// Update logical
	ch <- prometheus.MustNewConstMetric(c.quotaUsageLogical, prometheus.GaugeValue, q.Usage.Logical, q.ID, q.Path, n, q.Type)
	ch <- prometheus.MustNewConstMetric(c.quotaUsageInodes, prometheus.GaugeValue, q.Usage.Inodes, q.ID, q.Path, n, q.Type)
	ch <- prometheus.MustNewConstMetric(c.quotaUsagePhysical, prometheus.GaugeValue, q.Usage.Physical, q.ID, q.Path, n, q.Type)
	return nil
}

func (c *quotaCollector) updateThresholds(ch chan<- prometheus.Metric, q isiclient.IsiQuota, n string) error {
	//gather advisory thresholds
	var (
		ae  float64
		he  float64
		se  float64
		ale float64
		hle float64
		sle float64
		ok  bool
	)
	ch <- prometheus.MustNewConstMetric(c.quotaThresholdAdvisory, prometheus.GaugeValue, q.Thresholds.Advisory, q.ID, q.Path, n, q.Type)
	if q.Thresholds.AdvisoryExceeded {
		ae = 1
		ale, ok = q.Thresholds.AdvisoryLastExceeded.(float64)
		if !ok {
			ale = 0
			log.Warnf("Unable to convert advisory last exceeded timestamp to float: %s", q.Thresholds.AdvisoryLastExceeded)
		}
	} else {
		ae = 0
		ale = 0
	}
	ch <- prometheus.MustNewConstMetric(c.quotaThresholdAdvisoryExceeded, prometheus.GaugeValue, ae, q.ID, q.Path, n, q.Type)
	ch <- prometheus.MustNewConstMetric(c.quotaThresholdAdvisoryLastExceeded, prometheus.GaugeValue, ale, q.ID, q.Path, n, q.Type)

	//gather hard thresholds
	ch <- prometheus.MustNewConstMetric(c.quotaThresholdHard, prometheus.GaugeValue, q.Thresholds.Hard, q.ID, q.Path, n, q.Type)
	if q.Thresholds.HardExceeded {
		he = 1
		hle, ok = q.Thresholds.HardLastExceeded.(float64)
		if !ok {
			hle = 0
			log.Warnf("Unable to convert hard last exceeded timestamp to float: %s", q.Thresholds.HardLastExceeded)
		}
	} else {
		he = 0
		hle = 0
	}
	ch <- prometheus.MustNewConstMetric(c.quotaThresholdHardExceeded, prometheus.GaugeValue, he, q.ID, q.Path, n, q.Type)
	ch <- prometheus.MustNewConstMetric(c.quotaThresholdHardLastExceeded, prometheus.GaugeValue, hle, q.ID, q.Path, n, q.Type)

	//gather soft thresholds
	ch <- prometheus.MustNewConstMetric(c.quotaThresholdSoft, prometheus.GaugeValue, q.Thresholds.Soft, q.ID, q.Path, n, q.Type)
	if q.Thresholds.SoftExceeded {
		se = 1
		sle, ok = q.Thresholds.SoftLastExceeded.(float64)
		if !ok {
			sle = 0
			log.Warnf("Unable to convert soft last exceeded timestamp to float: %s", q.Thresholds.SoftLastExceeded)
		}
	} else {
		se = 0
		sle = 0
	}
	ch <- prometheus.MustNewConstMetric(c.quotaThresholdSoftExceeded, prometheus.GaugeValue, se, q.ID, q.Path, n, q.Type)
	ch <- prometheus.MustNewConstMetric(c.quotaThresholdSoftLastExceeded, prometheus.GaugeValue, sle, q.ID, q.Path, n, q.Type)
	ch <- prometheus.MustNewConstMetric(c.quotaThresholdSoftGrace, prometheus.GaugeValue, q.Thresholds.SoftGrace, q.ID, q.Path, n, q.Type)
	return nil
}
