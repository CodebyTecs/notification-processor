package processor

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/CodebyTecs/notification-processor/internal/storage"
)

const (
	defaultMaxAttempts = 3
	defaultRetryDelay  = 200 * time.Millisecond

	notificationStatusSent       = "sent"
	notificationStatusFailedTemp = "failed_temp"
	notificationStatusFailedPerm = "failed_perm"

	temporaryFailureMessage = "temporary error"
)

type Repository interface {
	InsertPoisonMessage(ctx context.Context, topic string, partition int, messageOffset int64, raw []byte, parseErr error) error
	UpsertEventAndNotifications(
		ctx context.Context,
		eventID string,
		userID int64,
		eventType string,
		eventTS time.Time,
		payload json.RawMessage,
		channels []string,
	) (createdEvent bool, notifications []storage.NotificationRow, err error)
	ListPendingNotificationsByEvent(ctx context.Context, eventID string) ([]storage.NotificationRow, error)
	MarkAttempt(ctx context.Context, notificationID int64, status string, lastErr *string) error
	UpdateEventStatusIfComplete(ctx context.Context, eventID string) (string, error)
}

type SendFunc func(ctx context.Context, userID int64, channel Channel, eventID string) error

type RetryFunc func(
	ctx context.Context,
	maxAttempts int,
	baseDelay time.Duration,
	fn func(ctx context.Context) error,
) (attempts int, finalErr error)

type HandlerOption func(*Handler)

type Handler struct {
	repo      Repository
	maxTries  int
	baseDelay time.Duration
	sendFn    SendFunc
	retryFn   RetryFunc
}

func NewHandler(repo Repository, opts ...HandlerOption) *Handler {
	h := &Handler{
		repo:      repo,
		maxTries:  defaultMaxAttempts,
		baseDelay: defaultRetryDelay,
		sendFn:    Send,
		retryFn:   RetryDelivery,
	}
	for _, opt := range opts {
		opt(h)
	}
	if h.maxTries < 1 {
		h.maxTries = 1
	}
	if h.baseDelay <= 0 {
		h.baseDelay = defaultRetryDelay
	}
	if h.sendFn == nil {
		h.sendFn = Send
	}
	if h.retryFn == nil {
		h.retryFn = RetryDelivery
	}
	return h
}

func WithMaxAttempts(max int) HandlerOption {
	return func(h *Handler) {
		if max > 0 {
			h.maxTries = max
		}
	}
}

func WithBaseRetryDelay(delay time.Duration) HandlerOption {
	return func(h *Handler) {
		if delay > 0 {
			h.baseDelay = delay
		}
	}
}

func WithSender(sendFn SendFunc) HandlerOption {
	return func(h *Handler) {
		if sendFn != nil {
			h.sendFn = sendFn
		}
	}
}

func WithRetry(retryFn RetryFunc) HandlerOption {
	return func(h *Handler) {
		if retryFn != nil {
			h.retryFn = retryFn
		}
	}
}

func (h *Handler) Handle(ctx context.Context, msg kafkago.Message) (commit bool, err error) {
	ev, commit, parseErr := h.parseAndValidate(ctx, msg)
	if parseErr != nil || commit {
		return commit, parseErr
	}

	channels, routingErr := ChannelsFor(ev.EventType)
	if routingErr != nil {
		return h.storePoisonAndCommit(ctx, msg, routingErr,
			"unknown type poison store failed",
			"unknown event_type committed as poison")
	}

	if _, _, upErr := h.repo.UpsertEventAndNotifications(
		ctx,
		ev.EventID,
		ev.UserID,
		string(ev.EventType),
		ev.Timestamp,
		ev.Payload,
		channelsToStrings(channels),
	); upErr != nil {
		return false, fmt.Errorf("upsert event/notifications: %w", upErr)
	}

	if err := h.deliverPendingNotifications(ctx, ev); err != nil {
		return false, err
	}

	if _, stErr := h.repo.UpdateEventStatusIfComplete(ctx, ev.EventID); stErr != nil {
		return false, fmt.Errorf("update event status: %w", stErr)
	}

	return true, nil
}

func (h *Handler) parseAndValidate(ctx context.Context, msg kafkago.Message) (Event, bool, error) {
	var ev Event
	if err := json.Unmarshal(msg.Value, &ev); err != nil {
		commit, commitErr := h.storePoisonAndCommit(ctx, msg, err, "poison store failed", "poison pill committed")
		return Event{}, commit, commitErr
	}

	if err := validateEvent(ev); err != nil {
		commit, commitErr := h.storePoisonAndCommit(ctx, msg, err, "invalid event poison store failed", "invalid event committed as poison")
		return Event{}, commit, commitErr
	}

	return ev, false, nil
}

func (h *Handler) storePoisonAndCommit(
	ctx context.Context,
	msg kafkago.Message,
	cause error,
	saveErrPrefix string,
	logPrefix string,
) (bool, error) {
	if err := h.repo.InsertPoisonMessage(ctx, msg.Topic, msg.Partition, msg.Offset, msg.Value, cause); err != nil {
		return false, fmt.Errorf("%s: %w", saveErrPrefix, err)
	}
	log.Printf("%s: topic=%s partition=%d offset=%d err=%v", logPrefix, msg.Topic, msg.Partition, msg.Offset, cause)
	return true, nil
}

func (h *Handler) deliverPendingNotifications(ctx context.Context, ev Event) error {
	pending, err := h.repo.ListPendingNotificationsByEvent(ctx, ev.EventID)
	if err != nil {
		return fmt.Errorf("list pending: %w", err)
	}

	for _, n := range pending {
		if n.Attempts >= h.maxTries {
			continue
		}
		if err := h.deliverNotification(ctx, ev.EventID, n); err != nil {
			return err
		}
	}
	return nil
}

func (h *Handler) deliverNotification(ctx context.Context, eventID string, n storage.NotificationRow) error {
	attempts, sendErr := h.retryFn(ctx, h.maxTries-n.Attempts, h.baseDelay, func(ctx context.Context) error {
		err := h.sendFn(ctx, n.UserID, Channel(n.Channel), eventID)
		if err == nil {
			log.Printf("DELIVERED user_id=%d channel=%s event_id=%s", n.UserID, n.Channel, eventID)
		}
		return err
	})

	if sendErr == nil {
		if err := h.markAttempts(ctx, n.ID, attempts, notificationStatusSent, nil); err != nil {
			return fmt.Errorf("mark sent attempts: %w", err)
		}
		return nil
	}

	finalStatus := notificationStatusFailedTemp
	if IsPermanent(sendErr) {
		finalStatus = notificationStatusFailedPerm
	}
	lastErr := sendErr.Error()
	if err := h.markAttempts(ctx, n.ID, attempts, finalStatus, &lastErr); err != nil {
		return fmt.Errorf("mark failed attempts: %w", err)
	}

	return nil
}

func (h *Handler) markAttempts(
	ctx context.Context,
	notificationID int64,
	attempts int,
	finalStatus string,
	finalErr *string,
) error {
	if attempts <= 0 {
		return nil
	}

	for attempt := 1; attempt <= attempts; attempt++ {
		status := finalStatus
		lastErr := finalErr

		if attempt < attempts {
			status = notificationStatusFailedTemp
			tmp := temporaryFailureMessage
			lastErr = &tmp
		}

		if status == notificationStatusSent {
			lastErr = nil
		}

		if err := h.repo.MarkAttempt(ctx, notificationID, status, lastErr); err != nil {
			return fmt.Errorf("mark attempt %d/%d status=%s: %w", attempt, attempts, status, err)
		}
	}

	return nil
}

func validateEvent(ev Event) error {
	if ev.EventID == "" || ev.UserID == 0 || ev.EventType == "" || ev.Timestamp.IsZero() {
		return fmt.Errorf(
			"invalid event: event_id/user_id/event_type/timestamp required (event_id=%q user_id=%d type=%q ts=%v)",
			ev.EventID,
			ev.UserID,
			ev.EventType,
			ev.Timestamp,
		)
	}
	return nil
}

func channelsToStrings(channels []Channel) []string {
	out := make([]string, 0, len(channels))
	for _, channel := range channels {
		out = append(out, string(channel))
	}
	return out
}
