package config

import "testing"

func TestLoadConsumerEnvironmentOverrides(t *testing.T) {
	t.Setenv("CONSUMER_METRICS_PORT", "2123")
	t.Setenv("KAFKA_CONSUMER_GROUP_ID", "consumer-env-test")
	t.Setenv("KAFKA_CONSUMER_BATCH_SIZE", "500")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.ConsumerMetricsPort != "2123" {
		t.Fatalf("ConsumerMetricsPort = %q, want %q", cfg.ConsumerMetricsPort, "2123")
	}
	if cfg.KafkaConsumerGroupID != "consumer-env-test" {
		t.Fatalf("KafkaConsumerGroupID = %q, want %q", cfg.KafkaConsumerGroupID, "consumer-env-test")
	}
	if cfg.KafkaBatchSize != 500 {
		t.Fatalf("KafkaBatchSize = %d, want %d", cfg.KafkaBatchSize, 500)
	}
}
