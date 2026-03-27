package main

import (
	"context"
	"encoding/json"
	"log"
	"math/rand"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/joho/godotenv"
	kafkago "github.com/segmentio/kafka-go"

	"github.com/CodebyTecs/notification-processor/internal/config"
	"github.com/CodebyTecs/notification-processor/internal/processor"
)

func main() {
	_ = godotenv.Load(".env")

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("config load: %v", err)
	}

	brokers := cfg.Kafka.ExternalBrokers
	w := &kafkago.Writer{
		Addr:         kafkago.TCP(brokers...),
		Topic:        cfg.Kafka.Topic,
		Balancer:     &kafkago.Hash{}, // key-based
		RequiredAcks: kafkago.RequireAll,
		BatchTimeout: 50 * time.Millisecond,
	}
	defer func() { _ = w.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	rand.Seed(time.Now().UnixNano())

	log.Printf("demo-producer started: brokers=%v topic=%s", brokers, cfg.Kafka.Topic)

	baseEvents := make([]processor.Event, 0, 30)
	for i := 0; i < 30; i++ {
		evType := pickType(i)
		userID := int64(10000 + rand.Intn(20)) // 20 пользователей
		payload := makePayload(evType, i)

		ev := processor.Event{
			EventID:   uuid.NewString(),
			UserID:    userID,
			EventType: evType,
			Timestamp: time.Now().UTC(),
			Payload:   payload,
		}
		baseEvents = append(baseEvents, ev)
	}

	dupes := []processor.Event{
		baseEvents[3],
		baseEvents[7],
		baseEvents[7],
		baseEvents[15],
	}

	var msgs []kafkago.Message
	for _, ev := range baseEvents {
		b, err := json.Marshal(ev)
		if err != nil {
			log.Fatalf("marshal event: %v", err)
		}
		msgs = append(msgs, kafkago.Message{
			Key:   []byte(formatKeyUserID(ev.UserID)),
			Value: b,
			Time:  time.Now(),
		})
	}
	for _, ev := range dupes {
		b, err := json.Marshal(ev)
		if err != nil {
			log.Fatalf("marshal dup event: %v", err)
		}
		msgs = append(msgs, kafkago.Message{
			Key:   []byte(formatKeyUserID(ev.UserID)),
			Value: b,
			Time:  time.Now(),
		})
	}

	msgs = append(msgs, kafkago.Message{
		Key:   []byte("poison"),
		Value: []byte(`{"event_id": "not-closed", "user_id": 123,`),
		Time:  time.Now(),
	})

	rand.Shuffle(len(msgs), func(i, j int) { msgs[i], msgs[j] = msgs[j], msgs[i] })

	if err := w.WriteMessages(ctx, msgs...); err != nil {
		log.Fatalf("write messages: %v", err)
	}

	log.Printf("demo-producer done: produced=%d (base=%d dupes=%d poison=1)",
		len(msgs), len(baseEvents), len(dupes),
	)
}

func pickType(i int) processor.EventType {
	switch i % 3 {
	case 0:
		return processor.EventOrderCreated
	case 1:
		return processor.EventPaymentReceived
	default:
		return processor.EventOrderShipped
	}
}

func makePayload(t processor.EventType, i int) json.RawMessage {
	switch t {
	case processor.EventOrderCreated:
		return json.RawMessage([]byte(`{"order_id":"ORD-` + itoa(i) + `","items":3,"amount":1999}`))
	case processor.EventPaymentReceived:
		return json.RawMessage([]byte(`{"order_id":"ORD-` + itoa(i) + `","payment_id":"PAY-` + itoa(i) + `","method":"card"}`))
	case processor.EventOrderShipped:
		return json.RawMessage([]byte(`{"order_id":"ORD-` + itoa(i) + `","tracking":"TRK-` + itoa(i) + `","carrier":"DHL"}`))
	default:
		return json.RawMessage([]byte(`{"i":` + itoa(i) + `}`))
	}
}

func formatKeyUserID(userID int64) string {
	return "user:" + itoa64(userID)
}

func itoa(n int) string {
	return strconv.Itoa(n)
}

func itoa64(n int64) string {
	return strconv.FormatInt(n, 10)
}
