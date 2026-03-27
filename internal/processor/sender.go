package processor

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
)

type TemporaryError struct{ msg string }

func (e TemporaryError) Error() string { return e.msg }

type PermanentError struct{ msg string }

func (e PermanentError) Error() string { return e.msg }

func IsTemporary(err error) bool {
	var te TemporaryError
	return errors.As(err, &te)
}

func IsPermanent(err error) bool {
	var pe PermanentError
	return errors.As(err, &pe)
}

func Send(ctx context.Context, userID int64, channel Channel, eventID string) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	r := rand.Float64()
	if r < 0.01 {
		return PermanentError{msg: fmt.Sprintf("permanent delivery failure (user_id=%d channel=%s event_id=%s)", userID, channel, eventID)}
	}
	if r < 0.11 {
		return TemporaryError{msg: fmt.Sprintf("temporary delivery failure (user_id=%d channel=%s event_id=%s)", userID, channel, eventID)}
	}
	return nil
}
