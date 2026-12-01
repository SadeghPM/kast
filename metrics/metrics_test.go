package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func TestMetricsRegisteredAndRecord(t *testing.T) {
	ActiveConnections.WithLabelValues("test-app").Inc()
	defer ActiveConnections.WithLabelValues("test-app").Dec()

	MessagesPublishedTotal.WithLabelValues("test-app").Add(2)
	WebsocketErrorsTotal.WithLabelValues("test-app", "auth").Inc()
	RestAPIEventsTotal.WithLabelValues("test-app").Inc()
	ChannelsActive.WithLabelValues("test-app").Set(3)
	MessagesDroppedTotal.WithLabelValues("test-app", "slow_consumer").Inc()

	families, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("Gather failed: %v", err)
	}

	found := make(map[string]*dto.MetricFamily, len(families))
	for _, fam := range families {
		found[fam.GetName()] = fam
	}

	for _, name := range []string{
		"pusher_active_connections",
		"pusher_messages_published_total",
		"pusher_websocket_errors_total",
		"pusher_rest_api_events_total",
		"pusher_channels_active",
		"pusher_messages_dropped_total",
	} {
		if _, ok := found[name]; !ok {
			t.Errorf("Expected metric %q to be gathered", name)
		}
	}
}
