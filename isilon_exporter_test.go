package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
)

type stubGathererFactory struct {
	filters []string
}

func (s *stubGathererFactory) GathererForFilters(filters []string) (prometheus.Gatherer, error) {
	s.filters = append([]string(nil), filters...)
	registry := prometheus.NewRegistry()
	registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "isilon_cached_test_metric",
		Help: "cached metric",
	}, func() float64 { return 1 }))
	return registry, nil
}

type badGathererFactory struct{}

func (b *badGathererFactory) GathererForFilters(filters []string) (prometheus.Gatherer, error) {
	return nil, http.ErrNotSupported
}

func TestHandlerServesCachedGathererOutput(t *testing.T) {
	factory := &stubGathererFactory{}
	req := httptest.NewRequest(http.MethodGet, "/metrics?collect[]=alpha", nil)
	recorder := httptest.NewRecorder()

	handler(factory).ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected 200 response, got %d", recorder.Code)
	}
	if len(factory.filters) != 1 || factory.filters[0] != "alpha" {
		t.Fatalf("expected handler to forward collect filter, got %v", factory.filters)
	}
	if !strings.Contains(recorder.Body.String(), "isilon_cached_test_metric") {
		t.Fatalf("expected cached metric in response body, got %q", recorder.Body.String())
	}
}

func TestHandlerRejectsInvalidFilters(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/metrics?collect[]=missing", nil)
	recorder := httptest.NewRecorder()

	handler(&badGathererFactory{}).ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 response, got %d", recorder.Code)
	}
}
