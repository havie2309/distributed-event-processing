package main

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestBuildMessagesUsesUniqueRunIDPrefix(t *testing.T) {
	users := makeUserPool(2)
	messages, err := buildMessages(batchRange{start: 10, end: 13}, users, "chaos-test")
	if err != nil {
		t.Fatalf("buildMessages() error = %v", err)
	}
	if len(messages) != 3 {
		t.Fatalf("len(messages) = %d, want 3", len(messages))
	}

	seen := make(map[string]struct{}, len(messages))
	for _, message := range messages {
		var event profileUpdatedEvent
		if err := json.Unmarshal(message.Value, &event); err != nil {
			t.Fatalf("json.Unmarshal() error = %v", err)
		}
		if !strings.HasPrefix(event.EventID, "chaos-test-") {
			t.Fatalf("EventID = %q, want chaos-test prefix", event.EventID)
		}
		if event.CorrelationID != event.EventID {
			t.Fatalf("CorrelationID = %q, want %q", event.CorrelationID, event.EventID)
		}
		if _, exists := seen[event.EventID]; exists {
			t.Fatalf("duplicate EventID %q", event.EventID)
		}
		seen[event.EventID] = struct{}{}
	}
}
