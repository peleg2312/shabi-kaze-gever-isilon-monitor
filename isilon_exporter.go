/*
Copyright 2018 Adobe
All Rights Reserved.

NOTICE: Adobe permits you to use, modify, and distribute this file in
accordance with the terms of the Adobe license agreement accompanying
it. If you have received this file from a source other than Adobe,
then your use, modification, or distribution of it requires the prior
written permission of Adobe.
*/
package main

import (
	"context"
	"fmt"
	"net/http"
	_ "net/http/pprof"
	"sort"
	"time"

	"github.com/adobe/prometheus-emcisilon-exporter/collector"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/prometheus/common/log"
	"github.com/prometheus/common/version"
	"gopkg.in/alecthomas/kingpin.v2"
)

type gathererFactory interface {
	GathererForFilters(filters []string) (prometheus.Gatherer, error)
}

// Registers the isilon_exporter as a prometheus collector
func init() {
	version.Version = "2.0.0"
	version.BuildDate = fmt.Sprintf("%v", time.Now())
	version.BuildUser = "panike"
	prometheus.MustRegister(version.NewCollector("prometheus_emcisilon_exporter"))
}

// Handler takes care of the local http traffic.
func handler(factory gathererFactory) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		filters := r.URL.Query()["collect[]"]
		log.Debugln("collect query:", filters)

		gatherer, err := factory.GathererForFilters(filters)
		if err != nil {
			log.Warnf("Could not create exporter: %s", err)
			w.WriteHeader(http.StatusBadRequest)
			w.Write([]byte(fmt.Sprintf("Could not create exporter: %s", err)))
			return
		}

		allGatherers := prometheus.Gatherers{
			prometheus.DefaultGatherer,
			gatherer,
		}

		h := promhttp.HandlerFor(allGatherers, promhttp.HandlerOpts{
			ErrorLog:      log.NewErrorLogger(),
			ErrorHandling: promhttp.ContinueOnError,
		})
		h.ServeHTTP(w, r)
	}
}

func main() {
	var (
		//HTTP Variables
		listenAddress = kingpin.Flag("web.listen-address", "Address on which to expose metrics and web interface.").Default(":9300").String()
		metricsPath   = kingpin.Flag("web.telemtry-path", "Path under which to expose metrics.").Default("/metrics").String()

		//Isilon Specific Variables
		cFQDN        = kingpin.Flag("isilon.cluster.fqdn", "FQDN for the isilon cluster to be scraped.").Default("localhost").String()
		cPort        = kingpin.Flag("isilon.cluster.port", "Port to connect to the isilon cluster.").Default("8080").String()
		cUname       = kingpin.Flag("isilon.cluster.username", "Username for access the isilon API.").Default("").String()
		cPwdenv      = kingpin.Flag("isilon.cluster.password.env", "Environment variable that contains the password for the Isilon cluster user.").Default("ISILON_CLUSTER_PASSWORD").String()
		cSite        = kingpin.Flag("isilon.cluster.site", "Data Center site the cluster is located in.").Default("").String()
		pollInterval = kingpin.Flag("isilon.poll-interval", "Background polling interval for OneFS metric collection.").Default("3m").Duration()
		quotaOnly    = kingpin.Flag("quota-only", "Set exporter to only collect quota information.").Default("false").Bool()
		quotaRetry   = kingpin.Flag("collector.quota.retry", "Number of time to attempt collection of quota metrics (default: 3).").Default("3").Int64()
	)

	log.AddFlags(kingpin.CommandLine)
	kingpin.Version(version.Print("prometheus-emcisilon-exporter"))
	kingpin.HelpFlag.Short('h')
	kingpin.Parse()

	if *cUname == "" {
		log.Fatalf("No cluster username specified.")
	}

	runtime, err := collector.NewRuntime(collector.RuntimeConfig{
		FQDN:        *cFQDN,
		Port:        *cPort,
		Username:    *cUname,
		Site:        *cSite,
		PasswordEnv: *cPwdenv,
		QuotaOnly:   *quotaOnly,
		QuotaRetry:  *quotaRetry,
	})
	if err != nil {
		log.Fatalf("Could not create runtime: %s", err)
	}

	collectors, err := collector.NewCollectors(runtime)
	if err != nil {
		log.Fatalf("Could not create collector set: %s", err)
	}

	log.Infoln("Started prometheus-emcisilon-exporter", version.Info())
	log.Infof("Pointed to cluster %s", runtime.Config.FQDN)
	log.Infoln("Build context", version.BuildContext())
	log.Infof("Background poll interval %s", pollInterval.String())

	log.Infof("Enable collectors:")
	collectorNames := make([]string, 0, len(collectors))
	for name := range collectors {
		collectorNames = append(collectorNames, name)
	}
	sort.Strings(collectorNames)
	for _, name := range collectorNames {
		log.Infof(" - %s", name)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	poller := collector.NewPollingGatherer(runtime, collectors, *pollInterval)
	poller.Start(ctx)

	http.HandleFunc(*metricsPath, handler(poller))
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`<html>
			<head><title>Isilon Exporter</title></head>
			<body>
			<h1>Isilon Exporter</h1>
			<p><a href="` + *metricsPath + `">Metrics</a></p>
			</body>
			</html>`))
	})

	log.Infoln("Listening on", *listenAddress)
	err = http.ListenAndServe(*listenAddress, nil)
	if err != nil {
		log.Fatal(err)
	}
}
