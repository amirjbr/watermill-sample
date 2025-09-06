package main

import (
	"encoding/json"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/ThreeDotsLabs/watermill/message"
	"watermill-nats-demo/internal/broker"
	"watermill-nats-demo/internal/orders"
)

func main() {
	// Config
	natsURL := getenv("NATS_URL", "nats://localhost:4222")
	logger := broker.NewLogger()

	// Publisher to NATS JetStream
	pub, err := broker.NewPublisher(natsURL, logger)
	if err != nil {
		log.Fatalf("publisher init: %v", err)
	}
	defer pub.Close() // closes NATS connection under the hood

	// Minimal HTTP API that creates an order and publishes an event
	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", func(w http.ResponseWriter, r *http.Request) {
		type req struct {
			OrderID   string  `json:"order_id"`
			UserEmail string  `json:"user_email"`
			Amount    float64 `json:"amount"`
		}
		var body req
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "invalid json", http.StatusBadRequest)
			return
		}

		evt := orders.OrderCreated{
			OrderID:   body.OrderID,
			UserEmail: body.UserEmail,
			Amount:    body.Amount,
			CreatedAt: time.Now().UTC(),
		}
		payload, _ := json.Marshal(evt)

		// Publish as a Watermill message (with UUID header).
		if err := pub.Publish(orders.TopicOrderCreated, message.NewMessage("", payload)); err != nil {
			http.Error(w, "publish failed: "+err.Error(), http.StatusInternalServerError)
			return
		}

		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "queued"})
	})

	srv := &http.Server{
		Addr:    ":8080",
		Handler: mux,
	}

	log.Println("Order API listening on :8080")
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
