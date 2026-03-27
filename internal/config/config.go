package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	DB    DBConfig
	Kafka KafkaConfig
}

type DBConfig struct {
	Host            string
	Port            int
	Name            string
	User            string
	Password        string
	SSLMode         string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
}

type KafkaConfig struct {
	ExternalBrokers []string
	Brokers         []string
	Topic           string
	GroupID         string
}

func Load() (Config, error) {
	host, err := requireString("DB_HOST")
	if err != nil {
		return Config{}, err
	}
	dbName, err := requireString("DB_NAME")
	if err != nil {
		return Config{}, err
	}
	user, err := requireString("DB_USER")
	if err != nil {
		return Config{}, err
	}
	pass, err := requireString("DB_PASSWORD")
	if err != nil {
		return Config{}, err
	}
	sslmode, err := requireString("DB_SSLMODE")
	if err != nil {
		return Config{}, err
	}
	port, err := requireInt("DB_PORT")
	if err != nil {
		return Config{}, err
	}

	exBrokersRaw, err := requireString("KAFKA_EXTERNAL_BROKERS")
	if err != nil {
		return Config{}, err
	}
	brokersRaw, err := requireString("KAFKA_BROKERS")
	if err != nil {
		return Config{}, err
	}
	exBrokers, err := parseCSV(exBrokersRaw)
	if err != nil {
		return Config{}, fmt.Errorf("parse KAFKA_EXTERNAL_BROKERS: %w", err)
	}
	brokers, err := parseCSV(brokersRaw)
	if err != nil {
		return Config{}, fmt.Errorf("parse KAFKA_BROKERS: %w", err)
	}
	topic, err := requireString("KAFKA_TOPIC")
	if err != nil {
		return Config{}, err
	}
	groupID, err := requireString("KAFKA_GROUP_ID")
	if err != nil {
		return Config{}, err
	}

	maxOpen, err := getenvInt("DB_MAX_OPEN_CONNS", 20)
	if err != nil {
		return Config{}, err
	}
	maxIdle, err := getenvInt("DB_MAX_IDLE_CONNS", 10)
	if err != nil {
		return Config{}, err
	}
	connMaxLifetime, err := getenvDuration("DB_CONN_MAX_LIFETIME", 5*time.Minute)
	if err != nil {
		return Config{}, err
	}

	return Config{
		DB: DBConfig{
			Host:            host,
			Port:            port,
			Name:            dbName,
			User:            user,
			Password:        pass,
			SSLMode:         sslmode,
			MaxOpenConns:    maxOpen,
			MaxIdleConns:    maxIdle,
			ConnMaxLifetime: connMaxLifetime,
		},
		Kafka: KafkaConfig{
			ExternalBrokers: exBrokers,
			Brokers:         brokers,
			Topic:           topic,
			GroupID:         groupID,
		},
	}, nil
}

func requireString(key string) (string, error) {
	v := os.Getenv(key)
	if v == "" {
		return "", fmt.Errorf("required env %s is not set", key)
	}
	return v, nil
}

func requireInt(key string) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return 0, fmt.Errorf("required env %s is not set", key)
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("env %s must be int: %w", key, err)
	}
	return n, nil
}

func getenvInt(key string, def int) (int, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return 0, fmt.Errorf("env %s must be int: %w", key, err)
	}
	return n, nil
}

func getenvDuration(key string, def time.Duration) (time.Duration, error) {
	v := os.Getenv(key)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, fmt.Errorf("env %s must be duration (e.g. 5s, 1m): %w", key, err)
	}
	return d, nil
}

func parseCSV(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		out = append(out, part)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("value must contain at least one non-empty item")
	}
	return out, nil
}
