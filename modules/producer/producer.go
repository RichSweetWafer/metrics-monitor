package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type Metric struct {
	Timestamp time.Time `json:"timestamp"`
	HostID    string    `json:"host_id"`
	CPUUsage  float64   `json:"cpu_usage"`
}

func GenerateMetric(numberOfHosts int) (metric Metric) {
	host := fmt.Sprintf("pc-%d", rand.IntN(numberOfHosts))

	metric = Metric{
		Timestamp: time.Now(),
		HostID:    host,
		CPUUsage:  rand.Float64(),
	}

	return
}

type Options struct {
	Messages    int
	NumHosts    int
	Topic       string
	SeedBrokers string
	Interval    time.Duration
}

func Produce(ctx context.Context, opts Options) error {
	fmt.Printf("[Producer] Running with parameters:\n\tNumber of messages:%d\n\tNumber of hosts: %d\n\tTopic: %s\n\tBrokers: %s\n", opts.Messages, opts.NumHosts, opts.Topic, opts.SeedBrokers)
	fmt.Println("[Procuder] Starting Kafka connection...")

	client, err := kgo.NewClient(
		kgo.SeedBrokers(opts.SeedBrokers),
	)

	if err != nil {
		return fmt.Errorf("[Producer] Failed to initialize Kafka client: %v", err)
	}

	defer client.Close()

	fmt.Println("[Procuder] Done.")

outer:
	for {
		for range opts.Messages {
			if ctx.Err() != nil {
				break outer
			}
			metric := GenerateMetric(opts.NumHosts)
			payload, err := json.Marshal(metric)
			if err != nil {
				return fmt.Errorf("[Producer] failed to marshal metric: %v", err)
			}

			record := &kgo.Record{
				Topic: opts.Topic,
				Key:   []byte(metric.HostID),
				Value: payload,
			}

			if err := client.ProduceSync(ctx, record).FirstErr(); err != nil {
				return fmt.Errorf("[Producer] failed to produce message: %v", err)
			}
		}
		fmt.Println("[Procuder] Produced a batch of messages, now sleep")
		time.Sleep(opts.Interval)
	}

	return nil
}

func run() error {
	numHosts, _ := strconv.Atoi(os.Getenv("PRODUCER_HOSTS"))
	numMessages, _ := strconv.Atoi(os.Getenv("PRODUCER_MESSAGES"))
	// TODO: watch for negative
	interval, _ := strconv.Atoi(os.Getenv("PRODUCER_INTERVAL"))
	opts := Options{
		Messages:    numMessages,
		NumHosts:    numHosts,
		Topic:       os.Getenv("PRODUCER_TOPIC"),
		SeedBrokers: os.Getenv("PRODUCER_BROKERS"),
		Interval:    time.Second * time.Duration(interval),
	}
	// flags := flag.NewFlagSet("metrics-producer", flag.ContinueOnError)
	// flags.IntVar(&opts.NumHosts, "hosts", 12, "Number of hosts that generate metrics")
	// flags.IntVar(&opts.Messages, "m", 50, "Number of generated metrics messages")
	// flags.DurationVar(&opts.Interval, "i", 3*time.Second, "Time interval between generations (3s, 5m)")
	// flags.StringVar(&opts.Topic, "topic", "system-metrics", "Kafka metrics topic")
	// flags.StringVar(&opts.SeedBrokers, "brokers", "localhost:9092", "Kafka brokers list")
	// if err := flags.Parse(os.Args[1:]); err != nil {
	// 	return err
	// }

	if opts.NumHosts < 0 {
		return fmt.Errorf("[Producer] Number of hosts cannot be negative: %d", opts.NumHosts)
	}

	if opts.Messages < 0 {
		return fmt.Errorf("[Producer] Number of hosts cannot be negative: %d", opts.NumHosts)
	}

	// Handle interrupt
	ctx, cancel := context.WithCancel(context.Background())

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigChan
		fmt.Println("\n[Producer] shutdown signal received. Stopping consumer...")
		cancel()
	}()

	return Produce(ctx, opts)
}

func main() {
	if err := run(); err != nil {
		slog.Error(err.Error())
		os.Exit(1)
	}
}
