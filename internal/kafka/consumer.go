package kafka

import (
	"context"
	"fmt"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/CodebyTecs/notification-processor/internal/config"
)

type Handler interface {
	Handle(ctx context.Context, msg kafkago.Message) (commit bool, err error)
}

type Consumer struct {
	cfg     config.KafkaConfig
	handler Handler

	consumers int
}

func NewConsumer(cfg config.KafkaConfig, handler Handler) *Consumer {
	return &Consumer{
		cfg:       cfg,
		handler:   handler,
		consumers: getenvInt("KAFKA_CONSUMERS", 3),
	}
}

func (c *Consumer) Run(ctx context.Context) error {
	if c.consumers < 1 {
		c.consumers = 1
	}

	var wg sync.WaitGroup
	errCh := make(chan error, c.consumers)

	for i := 0; i < c.consumers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()

			dialer := &kafkago.Dialer{
				Timeout:   10 * time.Second,
				DualStack: true,
				Resolver:  net.DefaultResolver,
			}

			r := kafkago.NewReader(kafkago.ReaderConfig{
				Brokers:     c.cfg.Brokers,
				GroupID:     c.cfg.GroupID,
				GroupTopics: []string{c.cfg.Topic},

				MinBytes: 1e3,
				MaxBytes: 10e6,
				MaxWait:  2 * time.Second,

				CommitInterval: 0,
				Dialer:         dialer,

				Logger:      log.New(os.Stdout, fmt.Sprintf("kafka[idx=%d] ", idx), log.LstdFlags),
				ErrorLogger: log.New(os.Stderr, fmt.Sprintf("kafka[idx=%d][err] ", idx), log.LstdFlags),
			})
			defer func() { _ = r.Close() }()

			log.Printf("kafka consumer started idx=%d brokers=%s topic=%s group=%s",
				idx, strings.Join(c.cfg.Brokers, ","), c.cfg.Topic, c.cfg.GroupID)

			for {
				msg, err := r.FetchMessage(ctx)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					errCh <- fmt.Errorf("fetch message (idx=%d): %w", idx, err)
					return
				}

				log.Printf("kafka message fetched idx=%d topic=%s partition=%d offset=%d key_len=%d value_len=%d",
					idx, msg.Topic, msg.Partition, msg.Offset, len(msg.Key), len(msg.Value))

				commit, hErr := c.handler.Handle(ctx, msg)
				if hErr != nil {
					log.Printf("handle error: idx=%d topic=%s partition=%d offset=%d err=%v",
						idx, msg.Topic, msg.Partition, msg.Offset, hErr)
				}

				if commit {
					if err := r.CommitMessages(ctx, msg); err != nil {
						errCh <- fmt.Errorf("commit message (idx=%d topic=%s partition=%d offset=%d): %w",
							idx, msg.Topic, msg.Partition, msg.Offset, err)
						return
					}
					log.Printf("kafka message committed idx=%d topic=%s partition=%d offset=%d",
						idx, msg.Topic, msg.Partition, msg.Offset)
				} else {
					log.Printf("kafka message NOT committed idx=%d topic=%s partition=%d offset=%d",
						idx, msg.Topic, msg.Partition, msg.Offset)
				}
			}
		}(i)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-ctx.Done():
		<-done
		return nil
	case err := <-errCh:
		return err
	case <-done:
		return nil
	}
}

func getenvInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	if n < 1 {
		return 1
	}
	return n
}
