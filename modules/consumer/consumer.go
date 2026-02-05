package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Metric struct {
	Timestamp time.Time `json:"timestamp"`
	HostID    string    `json:"host_id"`
	CPUUsage  float64   `json:"cpu_usage"`
}

type Options struct {
	Topic       string
	SeedBrokers string
	GroupID     string
}

func Consume(ctx context.Context, opts Options) error {
	fmt.Printf("[Consumer] Running with parameters:\n\tTopic: %s\n\tBrokers: %s\n", opts.Topic, opts.SeedBrokers)
	fmt.Println("[Consumer] Starting Kafka connection...")

	client, err := kgo.NewClient(
		kgo.SeedBrokers(opts.SeedBrokers),
		kgo.ConsumerGroup(opts.GroupID),
		kgo.ConsumeTopics(opts.Topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)

	if err != nil {
		return fmt.Errorf("[Consumer] Failed to initialize Kafka client: %v", err)
	}

	defer client.Close()

	fmt.Println("[Consumer] Connection created.")

	errorChannel := make(chan error, 1)
	defer close(errorChannel)

	logError := func(ch chan error, err error) {
		select {
		case ch <- err:
		default:
		}
	}

	go func() {
		for msg := range errorChannel {
			slog.Error(msg.Error())
		}
	}()

	for {

		fetches := client.PollFetches(ctx)

		if fetches.IsClientClosed() || ctx.Err() != nil {
			break
		}

		if errs := fetches.Errors(); len(errs) > 0 {
			logError(errorChannel, fmt.Errorf("[Consumer] fetch errors: %v", errs))
		}

		iter := fetches.RecordIter()
		for !iter.Done() {
			record := iter.Next()

			metric := Metric{}
			if err := json.Unmarshal(record.Value, &metric); err != nil {
				logError(errorChannel, fmt.Errorf("[Consumer] Failed to unmarshal metric %v", err))
			}

			fmt.Println("[Consumer] Got metric:", metric.Timestamp, metric.HostID, metric.CPUUsage)
		}
	}

	fmt.Println("[Consumer] Closing client connection...")
	return nil
}

func run() error {

	// Handle arguments
	opts := Options{
		Topic:       os.Getenv("CONSUMER_TOPIC"),
		SeedBrokers: os.Getenv("CONSUMER_BROKERS"),
		GroupID:     os.Getenv("CONSUMER_GROUP"),
	}
	// flags := flag.NewFlagSet("metrics-consumer", flag.ContinueOnError)
	// flags.StringVar(&opts.Topic, "topic", "system-metrics", "Kafka metrics topic")
	// flags.StringVar(&opts.SeedBrokers, "brokers", "localhost:9092", "Kafka brokers list")
	// if err := flags.Parse(os.Args[1:]); err != nil {
	// 	return err
	// }

	// Handle interrupt
	ctx, cancel := context.WithCancel(context.Background())

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigChan
		fmt.Println("\n[Consumer] shutdown signal received. Stopping consumer...")
		cancel()
	}()

	return Consume(ctx, opts)
}

func main() {
	if err := run(); err != nil {
		slog.Error(err.Error())
		log.Printf("ERROR: %+v", err)
		os.Exit(1)
	}
}
