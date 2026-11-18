package main

import (
	"context"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/finbud/finbud-backend/internal/config"
	"github.com/finbud/finbud-backend/internal/metrics"
	"github.com/finbud/finbud-backend/internal/repository"
	"github.com/finbud/finbud-backend/internal/service"
	"github.com/finbud/finbud-backend/pkg/database"
	kafkapkg "github.com/finbud/finbud-backend/pkg/kafka"
	redispkg "github.com/finbud/finbud-backend/pkg/redis"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("consumer: failed to load config: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	metricsSrv := &http.Server{
		Addr:    ":" + cfg.ConsumerMetricsPort,
		Handler: mux,
	}
	metricsListener, err := net.Listen("tcp", metricsSrv.Addr)
	if err != nil {
		log.Fatalf(
			"consumer: metrics listen failed addr=%s pid=%d: %v",
			metricsSrv.Addr,
			os.Getpid(),
			err,
		)
	}

	db, err := database.NewPostgresDB(cfg.PostgresDSN())
	if err != nil {
		log.Fatalf("consumer: failed to connect postgres: %v", err)
	}

	rdb, err := redispkg.NewRedisClient(cfg.RedisAddr, cfg.RedisPassword, cfg.RedisDB)
	if err != nil {
		log.Fatalf("consumer: failed to connect redis: %v", err)
	}

	consumer := kafkapkg.NewConsumer(cfg.KafkaBrokers, cfg.KafkaTopicProfileUpdated, cfg.KafkaConsumerGroupID)
	defer func() {
		if err := consumer.Close(); err != nil {
			log.Printf("consumer: close error: %v", err)
		}
	}()

	dlqProducer := kafkapkg.NewProducer(cfg.KafkaBrokers, cfg.KafkaTopicProfileDLQ)
	defer func() {
		if err := dlqProducer.Close(); err != nil {
			log.Printf("consumer: dlq producer close error: %v", err)
		}
	}()

	ingestRepo := repository.NewIngestedEventRepository(db)
	ingestService := service.NewIngestionService(
		ingestRepo,
		rdb,
		dlqProducer,
		cfg.KafkaMaxRetries,
		time.Duration(cfg.KafkaRetryBackoffMS)*time.Millisecond,
	)

	go func() {
		if err := metricsSrv.Serve(metricsListener); err != nil && err != http.ErrServerClosed {
			log.Printf("consumer: metrics server failed; shutting down: %v", err)
			stop()
		}
	}()

	log.Printf(
		"consumer: started pid=%d metrics=:%s/metrics topic=%s group=%s batch_size=%d",
		os.Getpid(),
		cfg.ConsumerMetricsPort,
		cfg.KafkaTopicProfileUpdated,
		cfg.KafkaConsumerGroupID,
		cfg.KafkaBatchSize,
	)

	for {
		select {
		case <-ctx.Done():
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := metricsSrv.Shutdown(shutdownCtx); err != nil {
				log.Printf("consumer: metrics shutdown error: %v", err)
			}
			cancel()
			log.Println("consumer: shutdown complete")
			return
		default:
		}

		msgs, err := consumer.FetchBatch(ctx, cfg.KafkaBatchSize, time.Duration(cfg.KafkaBatchWaitMS)*time.Millisecond)
		if err != nil {
			log.Printf("consumer: fetch error: %v", err)
			time.Sleep(300 * time.Millisecond)
			continue
		}
		if len(msgs) == 0 {
			continue
		}

		if err := ingestService.ProcessBatch(ctx, msgs); err != nil {
			log.Printf("consumer: process batch error: %v", err)
			time.Sleep(300 * time.Millisecond)
			continue
		}

		if err := consumer.CommitBatch(ctx, msgs); err != nil {
			log.Printf("consumer: commit error: %v", err)
			time.Sleep(300 * time.Millisecond)
			continue
		}
	}
}
