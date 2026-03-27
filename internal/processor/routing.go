package processor

import "fmt"

type Channel string

const (
	ChannelEmail Channel = "email"
	ChannelPush  Channel = "push"
	ChannelSMS   Channel = "sms"
)

func ChannelsFor(eventType EventType) ([]Channel, error) {
	switch eventType {
	case EventOrderCreated:
		return []Channel{ChannelEmail, ChannelPush}, nil
	case EventPaymentReceived:
		return []Channel{ChannelEmail}, nil
	case EventOrderShipped:
		return []Channel{ChannelPush, ChannelSMS}, nil
	default:
		return nil, fmt.Errorf("unknown event_type: %q", string(eventType))
	}
}
