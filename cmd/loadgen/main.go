// Command loadgen publishes synthetic EVENT_PROFILE_UPDATED events directly
// to Kafka for ingestion throughput benchmarks.
//
// Examples:
//
//	go run ./cmd/loadgen -count 10000
//	go run ./cmd/loadgen -count 200000 -workers 8 -batch-size 1000
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/google/uuid"
	kafkago "github.com/segmentio/kafka-go"
)

const eventProfileUpdated = "EVENT_PROFILE_UPDATED"

type options struct {
	brokers   []string
	topic     string
	count     int64
	batchSize int
	workers   int
	userPool  int
	timeout   time.Duration
	runID     string
}

type batchRange struct {
	start int64
	end   int64
}

type profileUpdatedEvent struct {
	Event         string           `json:"event"`
	EventID       string           `json:"event_id"`
	CorrelationID string           `json:"correlation_id"`
	UserID        string           `json:"user_id"`
	Timestamp     string           `json:"timestamp"`
	Data          financialProfile `json:"data"`
}

type financialProfile struct {
	UserID          string  `json:"user_id"`
	MonthlyIncome   float64 `json:"monthly_income"`
	MonthlyExpenses float64 `json:"monthly_expenses"`
	TotalDebt       float64 `json:"total_debt"`
	DebtAPR         float64 `json:"debt_apr"`
	SavingsBalance  float64 `json:"savings_balance"`
	CreditScore     int     `json:"credit_score"`
}

func main() {
	log.SetFlags(log.Ldate | log.Ltime | log.Lmicroseconds)

	if err := run(); err != nil {
		log.Fatalf("loadgen: %v", err)
	}
}

func run() error {
	opts, err := parseOptions()
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGINT,
		syscall.SIGTERM,
	)
	defer stop()

	if opts.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, opts.timeout)
		defer cancel()
	}

	writer := &kafkago.Writer{
		Addr:         kafkago.TCP(opts.brokers...),
		Topic:        opts.topic,
		Balancer:     &kafkago.Hash{},
		BatchSize:    opts.batchSize,
		BatchTimeout: 10 * time.Millisecond,
		RequiredAcks: kafkago.RequireOne,
		Async:        false,
	}
	defer func() {
		if err := writer.Close(); err != nil {
			log.Printf("loadgen: close writer: %v", err)
		}
	}()

	userIDs := makeUserPool(opts.userPool)
	startedAt := time.Now()
	var published atomic.Int64

	log.Printf(
		"loadgen: publishing run_id=%s count=%d topic=%s brokers=%s workers=%d batch_size=%d users=%d",
		opts.runID,
		opts.count,
		opts.topic,
		strings.Join(opts.brokers, ","),
		opts.workers,
		opts.batchSize,
		opts.userPool,
	)

	workerCtx, cancelWorkers := context.WithCancel(ctx)
	defer cancelWorkers()

	jobs := make(chan batchRange, opts.workers*2)
	var workers sync.WaitGroup
	var firstErr error
	var firstErrOnce sync.Once

	for workerID := 0; workerID < opts.workers; workerID++ {
		workers.Add(1)
		go func() {
			defer workers.Done()

			for job := range jobs {
				messages, err := buildMessages(job, userIDs, opts.runID)
				if err == nil {
					err = writer.WriteMessages(workerCtx, messages...)
				}
				if err != nil {
					firstErrOnce.Do(func() {
						firstErr = err
						cancelWorkers()
					})
					return
				}

				published.Add(int64(len(messages)))
			}
		}()
	}

	progressDone := make(chan struct{})
	go reportProgress(progressDone, startedAt, opts.count, &published)

dispatch:
	for start := int64(0); start < opts.count; start += int64(opts.batchSize) {
		end := min(start+int64(opts.batchSize), opts.count)
		select {
		case jobs <- batchRange{start: start, end: end}:
		case <-workerCtx.Done():
			break dispatch
		}
	}

	close(jobs)
	workers.Wait()
	close(progressDone)

	if firstErr != nil {
		return fmt.Errorf("publish after %d events: %w", published.Load(), firstErr)
	}
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("stopped after %d events: %w", published.Load(), err)
	}

	elapsed := time.Since(startedAt)
	rate := float64(published.Load()) / elapsed.Seconds()
	log.Printf(
		"loadgen: complete published=%d elapsed=%s throughput=%.2f events/sec",
		published.Load(),
		elapsed.Round(time.Millisecond),
		rate,
	)

	return nil
}

func parseOptions() (options, error) {
	brokersFlag := flag.String(
		"brokers",
		getEnv("KAFKA_BROKERS", "localhost:9092"),
		"comma-separated Kafka broker addresses",
	)
	topicFlag := flag.String(
		"topic",
		getEnv("KAFKA_TOPIC_PROFILE_UPDATED", eventProfileUpdated),
		"Kafka topic",
	)
	countFlag := flag.Int64("count", 10_000, "number of events to publish")
	batchSizeFlag := flag.Int("batch-size", 500, "events per Kafka write batch")
	workersFlag := flag.Int("workers", min(runtime.GOMAXPROCS(0), 8), "concurrent publishers")
	userPoolFlag := flag.Int("users", 10_000, "number of deterministic user IDs")
	timeoutFlag := flag.Duration("timeout", 10*time.Minute, "overall timeout; 0 disables it")
	runIDFlag := flag.String(
		"run-id",
		fmt.Sprintf("loadgen-%s-%s", time.Now().UTC().Format("20060102T150405Z"), uuid.NewString()[:8]),
		"unique event ID prefix (letters, digits, underscore, and hyphen only)",
	)
	flag.Parse()

	brokers := splitCSV(*brokersFlag)
	if len(brokers) == 0 {
		return options{}, fmt.Errorf("at least one Kafka broker is required")
	}
	if strings.TrimSpace(*topicFlag) == "" {
		return options{}, fmt.Errorf("topic must not be empty")
	}
	if *countFlag <= 0 {
		return options{}, fmt.Errorf("count must be positive")
	}
	if *batchSizeFlag <= 0 {
		return options{}, fmt.Errorf("batch-size must be positive")
	}
	if *workersFlag <= 0 {
		return options{}, fmt.Errorf("workers must be positive")
	}
	if *userPoolFlag <= 0 {
		return options{}, fmt.Errorf("users must be positive")
	}
	if *timeoutFlag < 0 {
		return options{}, fmt.Errorf("timeout must not be negative")
	}
	if matched, _ := regexp.MatchString(`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`, *runIDFlag); !matched {
		return options{}, fmt.Errorf("run-id must match [A-Za-z0-9][A-Za-z0-9_-]{0,63}")
	}

	return options{
		brokers:   brokers,
		topic:     strings.TrimSpace(*topicFlag),
		count:     *countFlag,
		batchSize: *batchSizeFlag,
		workers:   *workersFlag,
		userPool:  *userPoolFlag,
		timeout:   *timeoutFlag,
		runID:     *runIDFlag,
	}, nil
}

func buildMessages(job batchRange, userIDs []string, runID string) ([]kafkago.Message, error) {
	messages := make([]kafkago.Message, 0, job.end-job.start)

	for sequence := job.start; sequence < job.end; sequence++ {
		userID := userIDs[sequence%int64(len(userIDs))]
		eventID := fmt.Sprintf("%s-%012d", runID, sequence)
		event := profileUpdatedEvent{
			Event:         eventProfileUpdated,
			EventID:       eventID,
			CorrelationID: eventID,
			UserID:        userID,
			Timestamp:     time.Now().UTC().Format(time.RFC3339Nano),
			Data: financialProfile{
				UserID:          userID,
				MonthlyIncome:   3_000 + float64(sequence%2_000),
				MonthlyExpenses: 1_500 + float64(sequence%1_200),
				TotalDebt:       2_000 + float64(sequence%15_000),
				DebtAPR:         12 + float64(sequence%2_000)/100,
				SavingsBalance:  500 + float64(sequence%8_000),
				CreditScore:     580 + int(sequence%180),
			},
		}

		payload, err := json.Marshal(event)
		if err != nil {
			return nil, fmt.Errorf("marshal event %d: %w", sequence, err)
		}

		messages = append(messages, kafkago.Message{
			Key:   []byte(userID),
			Value: payload,
		})
	}

	return messages, nil
}

func makeUserPool(size int) []string {
	users := make([]string, size)
	for i := range users {
		users[i] = uuid.NewSHA1(
			uuid.NameSpaceURL,
			[]byte(fmt.Sprintf("finbud-loadgen-user-%d", i)),
		).String()
	}
	return users
}

func reportProgress(done <-chan struct{}, startedAt time.Time, total int64, published *atomic.Int64) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			count := published.Load()
			rate := float64(count) / time.Since(startedAt).Seconds()
			log.Printf(
				"loadgen: progress=%d/%d (%.1f%%) throughput=%.2f events/sec",
				count,
				total,
				100*float64(count)/float64(total),
				rate,
			)
		}
	}
}

func splitCSV(value string) []string {
	parts := strings.Split(value, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			result = append(result, trimmed)
		}
	}
	return result
}

func getEnv(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok && strings.TrimSpace(value) != "" {
		return value
	}
	return fallback
}
