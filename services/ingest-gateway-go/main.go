package main

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/segmentio/kafka-go"
)

type Telemetry struct {
	DeviceID  string                 `json:"device_id"`
	TS        string                 `json:"ts"`
	Lat       float64                `json:"lat"`
	Lon       float64                `json:"lon"`
	TempC     *float64               `json:"temp_c,omitempty"`
	Humidity  *float64               `json:"humidity,omitempty"`
	BatteryV  *float64               `json:"battery_v,omitempty"`
	DoorOpen  *bool                  `json:"door_open,omitempty"`
	Meta      map[string]interface{} `json:"meta,omitempty"`
}

func main() {
	brokers := getenv("KAFKA_BROKERS", "localhost:9092")
	topic := getenv("RAW_TOPIC", "raw.telemetry")

	w := &kafka.Writer{
		Addr:     kafka.TCP(brokers),
		Topic:    topic,
		Balancer: &kafka.LeastBytes{},
	}
	defer w.Close()

	r := chi.NewRouter()
	r.Post("/ingest", func(wr http.ResponseWriter, req *http.Request) {
		var t Telemetry
		if err := json.NewDecoder(req.Body).Decode(&t); err != nil {
			log.Println("decode error:", err)
			wr.WriteHeader(http.StatusBadRequest)
			return
		}
		if t.TS == "" {
			t.TS = time.Now().UTC().Format(time.RFC3339)
		}
		b, _ := json.Marshal(t)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if err := w.WriteMessages(ctx, kafka.Message{Value: b}); err != nil {
			log.Println("kafka write error:", err)
			wr.WriteHeader(http.StatusInternalServerError)
			return
		}
		wr.WriteHeader(http.StatusAccepted)
	})

	log.Println("ingest-gateway-go listening on :8081")
	log.Fatal(http.ListenAndServe(":8081", r))
}

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" { return v }
	return def
}
