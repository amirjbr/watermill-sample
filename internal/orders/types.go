package orders

import "time"

const TopicOrderCreated = "orders_pending"

type OrderCreated struct {
	OrderID   string    `json:"order_id"`
	UserEmail string    `json:"user_email"`
	Amount    float64   `json:"amount"`
	CreatedAt time.Time `json:"created_at"`
}
