package config

import (
	"reflect"
	"testing"
)

func TestParseCSV(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		want    []string
		wantErr bool
	}{
		{name: "single", raw: "broker:9092", want: []string{"broker:9092"}},
		{name: "many with spaces", raw: "broker-1:9092, broker-2:9092", want: []string{"broker-1:9092", "broker-2:9092"}},
		{name: "empty parts are skipped", raw: "broker:9092,,", want: []string{"broker:9092"}},
		{name: "only spaces", raw: "   ,   ", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseCSV(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("unexpected parse result: got=%v want=%v", got, tc.want)
			}
		})
	}
}

func TestLoadParsesKafkaBrokers(t *testing.T) {
	setRequiredEnv(t)
	t.Setenv("KAFKA_BROKERS", "broker-1:9092,broker-2:9092")
	t.Setenv("KAFKA_EXTERNAL_BROKERS", "localhost:29092, localhost:39092")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load returned error: %v", err)
	}

	wantInternal := []string{"broker-1:9092", "broker-2:9092"}
	wantExternal := []string{"localhost:29092", "localhost:39092"}

	if !reflect.DeepEqual(cfg.Kafka.Brokers, wantInternal) {
		t.Fatalf("unexpected internal brokers: got=%v want=%v", cfg.Kafka.Brokers, wantInternal)
	}
	if !reflect.DeepEqual(cfg.Kafka.ExternalBrokers, wantExternal) {
		t.Fatalf("unexpected external brokers: got=%v want=%v", cfg.Kafka.ExternalBrokers, wantExternal)
	}
}

func setRequiredEnv(t *testing.T) {
	t.Helper()
	t.Setenv("DB_HOST", "db")
	t.Setenv("DB_PORT", "5432")
	t.Setenv("DB_NAME", "notifications")
	t.Setenv("DB_USER", "postgres")
	t.Setenv("DB_PASSWORD", "postgres")
	t.Setenv("DB_SSLMODE", "disable")
	t.Setenv("KAFKA_BROKERS", "broker:9092")
	t.Setenv("KAFKA_EXTERNAL_BROKERS", "localhost:29092")
	t.Setenv("KAFKA_TOPIC", "user-events")
	t.Setenv("KAFKA_GROUP_ID", "notification-processor")
}
