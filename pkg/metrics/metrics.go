package metrics

import (
	"github.com/prometheus/client_golang/prometheus"

	"github.com/spegel-org/spegel/pkg/httpx"
)

var (
	// DefaultRegisterer and DefaultGatherer are the implementations of the
	// prometheus Registerer and Gatherer interfaces that all metrics operations
	// will use. They are variables so that packages that embed this library can
	// replace them at runtime, instead of having to pass around specific
	// registries.
	DefaultRegisterer = prometheus.DefaultRegisterer
	DefaultGatherer   = prometheus.DefaultGatherer
)

var (
	pushDurationBuckets = []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 90, 110, 120, 180, 240, 300, 450, 590, 600}

	MirrorRequestsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "spegel_mirror_requests_total",
		Help: "Total number of mirror requests.",
	}, []string{"registry", "cache"})
	MirrorLastSuccessTimestamp = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "spegel_mirror_last_success_timestamp_seconds",
		Help: "The timestamp of the last successful mirror request.",
	})
	ResolveDurHistogram = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "spegel_resolve_duration_seconds",
		Help: "The duration for router to resolve a peer.",
	}, []string{"router"})
	AdvertisedImageTags = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "spegel_advertised_image_tags",
		Help: "Number of image tags advertised to be available.",
	}, []string{"registry"})
	AdvertisedImageDigests = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "spegel_advertised_image_digests",
		Help: "Number of image digests advertised to be available.",
	}, []string{"registry"})
	AdvertisedContentDigests = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "spegel_advertised_content_digests",
		Help: "Number of content digests advertised to be available.",
	}, []string{"registry"})
	PushRequestDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "spegel_push_request_duration_seconds",
		Help:    "Time spent serving digest checks, blob commits and manifest puts.",
		Buckets: pushDurationBuckets,
	}, []string{"upstream_mode", "operation", "code"})
	UpstreamWaitDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "spegel_push_upstream_wait_duration_seconds",
		Help:    "Time spent waiting for upstream during a synchronous push request.",
		Buckets: pushDurationBuckets,
	}, []string{"upstream_mode", "operation", "result"})
)

func Register() {
	DefaultRegisterer.MustRegister(MirrorRequestsTotal)
	DefaultRegisterer.MustRegister(MirrorLastSuccessTimestamp)
	DefaultRegisterer.MustRegister(ResolveDurHistogram)
	DefaultRegisterer.MustRegister(AdvertisedImageTags)
	DefaultRegisterer.MustRegister(AdvertisedImageDigests)
	DefaultRegisterer.MustRegister(AdvertisedContentDigests)
	DefaultRegisterer.MustRegister(PushRequestDuration, UpstreamWaitDuration)
	httpx.RegisterMetrics(DefaultRegisterer)
}
