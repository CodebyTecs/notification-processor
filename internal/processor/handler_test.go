package processor

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/CodebyTecs/notification-processor/internal/storage"
)

type markCall struct {
	id     int64
	status string
	last   *string
}

type fakeRepo struct {
	poisonCalls int
	poisonErr   error

	upsertCalls int
	upsertErr   error
	upsertInput struct {
		eventID  string
		userID   int64
		event    string
		channels []string
	}

	pending    []storage.NotificationRow
	pendingErr error

	markCalls []markCall
	markErr   error

	updateCalls int
	updateErr   error
}

func (f *fakeRepo) InsertPoisonMessage(ctx context.Context, topic string, partition int, messageOffset int64, raw []byte, parseErr error) error {
	f.poisonCalls++
	return f.poisonErr
}

func (f *fakeRepo) UpsertEventAndNotifications(
	ctx context.Context,
	eventID string,
	userID int64,
	eventType string,
	eventTS time.Time,
	payload json.RawMessage,
	channels []string,
) (createdEvent bool, notifications []storage.NotificationRow, err error) {
	f.upsertCalls++
	f.upsertInput.eventID = eventID
	f.upsertInput.userID = userID
	f.upsertInput.event = eventType
	f.upsertInput.channels = append([]string(nil), channels...)
	if f.upsertErr != nil {
		return false, nil, f.upsertErr
	}
	return true, nil, nil
}

func (f *fakeRepo) ListPendingNotificationsByEvent(ctx context.Context, eventID string) ([]storage.NotificationRow, error) {
	if f.pendingErr != nil {
		return nil, f.pendingErr
	}
	out := make([]storage.NotificationRow, len(f.pending))
	copy(out, f.pending)
	return out, nil
}

func (f *fakeRepo) MarkAttempt(ctx context.Context, notificationID int64, status string, lastErr *string) error {
	f.markCalls = append(f.markCalls, markCall{id: notificationID, status: status, last: lastErr})
	return f.markErr
}

func (f *fakeRepo) UpdateEventStatusIfComplete(ctx context.Context, eventID string) (string, error) {
	f.updateCalls++
	if f.updateErr != nil {
		return "", f.updateErr
	}
	return "done", nil
}

func TestHandlerHandle_InvalidJSONCommitsPoison(t *testing.T) {
	repo := &fakeRepo{}
	h := NewHandler(repo)

	msg := kafkago.Message{Topic: "user-events", Partition: 0, Offset: 1, Value: []byte("{")}
	commit, err := h.Handle(context.Background(), msg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !commit {
		t.Fatalf("expected commit=true for poison message")
	}
	if repo.poisonCalls != 1 {
		t.Fatalf("expected one poison insert, got=%d", repo.poisonCalls)
	}
	if repo.upsertCalls != 0 {
		t.Fatalf("upsert must not be called for invalid json")
	}
}

func TestHandlerHandle_UnknownTypeCommitsPoison(t *testing.T) {
	repo := &fakeRepo{}
	h := NewHandler(repo)

	msg := buildMessage(t, Event{
		EventID:   "11111111-1111-1111-1111-111111111111",
		UserID:    42,
		EventType: EventType("unexpected"),
		Timestamp: time.Now().UTC(),
		Payload:   json.RawMessage(`{"foo":"bar"}`),
	})

	commit, err := h.Handle(context.Background(), msg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !commit {
		t.Fatalf("expected commit=true for unknown event type")
	}
	if repo.poisonCalls != 1 {
		t.Fatalf("expected one poison insert, got=%d", repo.poisonCalls)
	}
	if repo.upsertCalls != 0 {
		t.Fatalf("upsert must not be called for unknown event type")
	}
}

func TestHandlerHandle_UpsertErrorDoesNotCommit(t *testing.T) {
	repo := &fakeRepo{upsertErr: errors.New("db unavailable")}
	h := NewHandler(repo)

	msg := buildMessage(t, Event{
		EventID:   "11111111-1111-1111-1111-111111111111",
		UserID:    42,
		EventType: EventOrderCreated,
		Timestamp: time.Now().UTC(),
		Payload:   json.RawMessage(`{"foo":"bar"}`),
	})

	commit, err := h.Handle(context.Background(), msg)
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if commit {
		t.Fatalf("expected commit=false when upsert fails")
	}
	if repo.poisonCalls != 0 {
		t.Fatalf("poison table must not be used for db upsert errors")
	}
	if repo.updateCalls != 0 {
		t.Fatalf("event status update must not be called after upsert error")
	}
}

func TestHandlerHandle_DeliveryMarksIntermediateAndFinalStatuses(t *testing.T) {
	repo := &fakeRepo{
		pending: []storage.NotificationRow{{
			ID:       10,
			EventID:  "11111111-1111-1111-1111-111111111111",
			UserID:   42,
			Channel:  "email",
			Status:   "pending",
			Attempts: 0,
		}},
	}

	sendCalls := 0
	sender := func(ctx context.Context, userID int64, channel Channel, eventID string) error {
		sendCalls++
		if sendCalls == 1 {
			return TemporaryError{msg: "temporary timeout"}
		}
		return nil
	}

	h := NewHandler(
		repo,
		WithSender(sender),
		WithMaxAttempts(3),
		WithBaseRetryDelay(time.Nanosecond),
	)

	msg := buildMessage(t, Event{
		EventID:   "11111111-1111-1111-1111-111111111111",
		UserID:    42,
		EventType: EventOrderCreated,
		Timestamp: time.Now().UTC(),
		Payload:   json.RawMessage(`{"foo":"bar"}`),
	})

	commit, err := h.Handle(context.Background(), msg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !commit {
		t.Fatalf("expected commit=true on successful processing")
	}
	if sendCalls != 2 {
		t.Fatalf("expected 2 send attempts, got=%d", sendCalls)
	}
	if len(repo.markCalls) != 2 {
		t.Fatalf("expected 2 mark attempts, got=%d", len(repo.markCalls))
	}
	if repo.markCalls[0].status != notificationStatusFailedTemp {
		t.Fatalf("unexpected first status: got=%s want=%s", repo.markCalls[0].status, notificationStatusFailedTemp)
	}
	if repo.markCalls[1].status != notificationStatusSent {
		t.Fatalf("unexpected second status: got=%s want=%s", repo.markCalls[1].status, notificationStatusSent)
	}
	if repo.updateCalls != 1 {
		t.Fatalf("expected one event status update, got=%d", repo.updateCalls)
	}
}

func buildMessage(t *testing.T, event Event) kafkago.Message {
	t.Helper()
	b, err := json.Marshal(event)
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	return kafkago.Message{
		Topic:     "user-events",
		Partition: 0,
		Offset:    100,
		Value:     b,
	}
}
