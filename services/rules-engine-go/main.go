package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	"github.com/segmentio/kafka-go"
)

type Telemetry struct {
	DeviceID string  `json:"device_id"`
	TS       string  `json:"ts"`
	TempC    *float64 `json:"temp_c,omitempty"`
}

type Alert struct {
	DeviceID string `json:"device_id"`
	TS       string `json:"ts"`
	Type     string `json:"type"`
	Msg      string `json:"msg"`
}

func main() {
	brokers := getenv("KAFKA_BROKERS", "localhost:9092")
	inTopic := getenv("IN_TOPIC", "norm.telemetry")
	outTopic := getenv("OUT_TOPIC", "alerts.events")

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{brokers},
		Topic:    inTopic,
		GroupID:  "rules-engine",
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})
	defer r.Close()

	w := &kafka.Writer{
		Addr:     kafka.TCP(brokers),
		Topic:    outTopic,
		Balancer: &kafka.LeastBytes{},
	}
	defer w.Close()

	log.Println("rules-engine-go consuming", inTopic)
	for {
		m, err := r.ReadMessage(context.Background())
		if err != nil { log.Fatal(err) }
		var t Telemetry
		if err := json.Unmarshal(m.Value, &t); err != nil { continue }
		// toy rule: temp > 8°C -> alert
		if t.TempC != nil && *t.TempC > 8.0 {
			al := Alert{DeviceID: t.DeviceID, TS: now(), Type: "TEMP_HIGH", Msg: "Temp above 8C"}
			b, _ := json.Marshal(al)
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_ = w.WriteMessages(ctx, kafka.Message{Value: b})
			cancel()
		}
	}
}

func now() string { return time.Now().UTC().Format(time.RFC3339) }

func getenv(k, def string) string { if v := os.Getenv(k); v != "" { return v }; return def }
