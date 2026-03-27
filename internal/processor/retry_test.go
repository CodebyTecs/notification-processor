package processor

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestRetryDelivery_SuccessAfterTemporaryErrors(t *testing.T) {
	ctx := context.Background()
	calls := 0

	attempts, err := RetryDelivery(ctx, 3, time.Nanosecond, func(ctx context.Context) error {
		calls++
		if calls < 3 {
			return TemporaryError{msg: "tmp"}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if attempts != 3 {
		t.Fatalf("unexpected attempts: got=%d want=3", attempts)
	}
}

func TestRetryDelivery_StopsOnPermanentError(t *testing.T) {
	ctx := context.Background()

	attempts, err := RetryDelivery(ctx, 5, time.Nanosecond, func(ctx context.Context) error {
		return PermanentError{msg: "perm"}
	})
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if !IsPermanent(err) {
		t.Fatalf("expected permanent error, got: %v", err)
	}
	if attempts != 1 {
		t.Fatalf("unexpected attempts: got=%d want=1", attempts)
	}
}

func TestRetryDelivery_ContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	attempts, err := RetryDelivery(ctx, 3, time.Nanosecond, func(ctx context.Context) error {
		return errors.New("should not run")
	})
	if err == nil {
		t.Fatalf("expected context error, got nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got: %v", err)
	}
	if attempts != 0 {
		t.Fatalf("unexpected attempts: got=%d want=0", attempts)
	}
}
