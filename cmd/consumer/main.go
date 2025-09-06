package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/ThreeDotsLabs/watermill"
	"github.com/ThreeDotsLabs/watermill/message"

	"watermill-nats-demo/internal/broker"
	"watermill-nats-demo/internal/orders"
)

func main() {
	natsURL := getenv("NATS_URL", "nats://localhost:4222")
	logger := broker.NewLogger()

	// Build NATS JetStream Subscriber (durablePrefix lets us resume after restarts).
	sub, err := broker.NewSubscriber(natsURL, "notifier", logger)
	if err != nil {
		log.Fatalf("subscriber init: %v", err)
	}
	defer sub.Close()

	// Watermill Router (note: from the message package)
	r, err := message.NewRouter(message.RouterConfig{
		CloseTimeout: time.Second * 30,
	}, logger)
	if err != nil {
		log.Fatal(err)
	}

	// Handler: consume orders.created and "process" (here: print and ack).
	r.AddNoPublisherHandler(
		"notify_user_on_order_created", // handler name
		orders.TopicOrderCreated,       // topic to subscribe
		sub,                            // Subscriber
		func(msg *message.Message) error { // business logic
			// Decode JSON
			var evt orders.OrderCreated
			if err := json.Unmarshal(msg.Payload, &evt); err != nil {
				logger.Error("invalid payload", err, watermill.LogFields{"uuid": msg.UUID})
				// Nack will cause JetStream redelivery according to policy.
				msg.Nack()
				return nil // returning nil avoids router-level retry; Nack triggers broker retry
			}

			log.Printf("[Notifier] sending email to %s about order %s (%.2f)\n",
				evt.UserEmail, evt.OrderID, evt.Amount)

			// Acknowledge successful processing (JetStream will advance the consumer sequence).
			msg.Ack()
			return nil
		},
	)

	// Start the router (non-blocking)
	go func() {
		if err := r.Run(context.Background()); err != nil {
			log.Fatalf("router run: %v", err)
		}
	}()

	// Wait for SIGINT/SIGTERM and shut down gracefully.
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	<-sig
	_ = r.Close() // stop consuming; acks/nacks in-flight will be honored
	log.Println("Notifier stopped")
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
