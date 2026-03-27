package processor

import "testing"

func TestChannelsFor(t *testing.T) {
	tests := []struct {
		name      string
		eventType EventType
		want      []Channel
		wantErr   bool
	}{
		{name: "order created", eventType: EventOrderCreated, want: []Channel{ChannelEmail, ChannelPush}},
		{name: "payment received", eventType: EventPaymentReceived, want: []Channel{ChannelEmail}},
		{name: "order shipped", eventType: EventOrderShipped, want: []Channel{ChannelPush, ChannelSMS}},
		{name: "unknown", eventType: EventType("unknown"), wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ChannelsFor(tc.eventType)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("unexpected length: got=%d want=%d", len(got), len(tc.want))
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("unexpected channel at idx=%d: got=%q want=%q", i, got[i], tc.want[i])
				}
			}
		})
	}
}
