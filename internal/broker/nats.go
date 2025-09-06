package broker

import (
	"fmt"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	wm_nats "github.com/ThreeDotsLabs/watermill-nats/v2/pkg/nats"
	"github.com/ThreeDotsLabs/watermill/message"
)

// NewLogger returns a Watermill std logger (stderr). Set debug/trace to true while developing.
func NewLogger() watermill.LoggerAdapter {
	return watermill.NewStdLogger(true, false) // debug=true, trace=false
}

// NewPublisher builds a JetStream-backed NATS Publisher.
func NewPublisher(natsURL string, logger watermill.LoggerAdapter) (*wm_nats.Publisher, error) {
	cfg := wm_nats.PublisherConfig{
		URL:       natsURL,
		Marshaler: wm_nats.JSONMarshaler{}, // for outbound messages
		JetStream: wm_nats.JetStreamConfig{
			AutoProvision: true,
			TrackMsgId:    true, // use Watermill UUID as NATS Msg-Id for de-dup
		},
	}
	return wm_nats.NewPublisher(cfg, logger)
}

// NewSubscriber builds a JetStream-backed NATS Subscriber.
func NewSubscriber(natsURL, durablePrefix string, logger watermill.LoggerAdapter) (*wm_nats.Subscriber, error) {
	cfg := wm_nats.SubscriberConfig{
		URL:         natsURL,
		Unmarshaler: wm_nats.JSONMarshaler{}, // <-- FIX: use Unmarshaler for inbound messages
		// Optional niceties:
		QueueGroupPrefix: durablePrefix,    // aligns queue group with your durable
		AckWaitTimeout:   30 * time.Second, // redeliver if not acked in time
		SubscribeTimeout: 30 * time.Second, // how long to wait for sub creation
		JetStream: wm_nats.JetStreamConfig{
			AutoProvision: true,
			DurablePrefix: durablePrefix, // durable consumer name base
			// AckAsync is available on some versions; safe to omit if your version doesn't expose it.
			// AckAsync:      false,
		},
	}
	return wm_nats.NewSubscriber(cfg, logger)
}

// Helper to wrap publishing a struct with JSON body.
func PublishJSON(pub message.Publisher, topic string, data []byte) error {
	msg := message.NewMessage(watermill.NewUUID(), data)
	if err := pub.Publish(topic, msg); err != nil {
		return fmt.Errorf("publish: %w", err)
	}
	return nil
}
