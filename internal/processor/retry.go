package processor

import (
	"context"
	"time"
)

func RetryDelivery(
	ctx context.Context,
	maxAttempts int,
	baseDelay time.Duration,
	fn func(ctx context.Context) error,
) (attempts int, finalErr error) {
	if maxAttempts <= 0 {
		return 0, nil
	}
	if baseDelay <= 0 {
		baseDelay = 200 * time.Millisecond
	}

	var lastErr error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		select {
		case <-ctx.Done():
			return attempt - 1, ctx.Err()
		default:
		}

		err := fn(ctx)
		if err == nil {
			return attempt, nil
		}
		lastErr = err

		if IsPermanent(err) {
			return attempt, err
		}

		if attempt < maxAttempts {
			delay := baseDelay * (1 << (attempt - 1))
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return attempt, ctx.Err()
			case <-timer.C:
			}
		}
	}

	return maxAttempts, lastErr
}
