package processor

import (
	"encoding/json"
	"time"
)

type EventType string

const (
	EventOrderCreated    EventType = "order_created"
	EventPaymentReceived EventType = "payment_received"
	EventOrderShipped    EventType = "order_shipped"
)

type Event struct {
	EventID   string          `json:"event_id"`
	UserID    int64           `json:"user_id"`
	EventType EventType       `json:"event_type"`
	Timestamp time.Time       `json:"timestamp"`
	Payload   json.RawMessage `json:"payload"`
}
