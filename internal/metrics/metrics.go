package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	ActiveConnections = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "pusher_active_connections",
			Help: "Current number of active WebSocket connections per app",
		},
		[]string{"app_id"},
	)

	MessagesPublishedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pusher_messages_published_total",
			Help: "Accepted application event publishes per app, counted once per destination channel",
		},
		[]string{"app_id"},
	)

	MessagesEnqueuedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pusher_messages_enqueued_total",
			Help: "Channel event frames queued successfully for individual WebSocket clients",
		},
		[]string{"app_id"},
	)

	WebsocketErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pusher_websocket_errors_total",
			Help: "Total number of WebSocket errors per app",
		},
		[]string{"app_id", "type"},
	)

	RestAPIEventsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pusher_rest_api_events_total",
			Help: "Total number of events published via the REST API per app",
		},
		[]string{"app_id"},
	)

	ChannelsActive = promauto.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "pusher_channels_active",
			Help: "Current number of active channels per app",
		},
		[]string{"app_id"},
	)

	MessagesDroppedTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Name: "pusher_messages_dropped_total",
			Help: "Client disconnections caused by failed outbound enqueues, per app and reason",
		},
		[]string{"app_id", "reason"},
	)
)

func RemoveApp(appID string) {
	ActiveConnections.DeleteLabelValues(appID)
	ChannelsActive.DeleteLabelValues(appID)
	MessagesPublishedTotal.DeleteLabelValues(appID)
	MessagesEnqueuedTotal.DeleteLabelValues(appID)
	RestAPIEventsTotal.DeleteLabelValues(appID)
	labels := prometheus.Labels{"app_id": appID}
	WebsocketErrorsTotal.DeletePartialMatch(labels)
	MessagesDroppedTotal.DeletePartialMatch(labels)
}
