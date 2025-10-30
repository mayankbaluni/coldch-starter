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

type CommandJob struct {
	JobID    string `json:"job_id"`
	DeviceID string `json:"device_id"`
	Kind     string `json:"kind"` // e.g., "DCX_DOWNLOAD"
	Params   map[string]string `json:"params,omitempty"`
}

func main() {
	brokers := getenv("KAFKA_BROKERS", "localhost:9092")
	topic := getenv("CMD_TOPIC", "commands.jobs")

	w := &kafka.Writer{ Addr: kafka.TCP(brokers), Topic: topic, Balancer: &kafka.LeastBytes{} }
	defer w.Close()

	r := chi.NewRouter()
	r.Post("/commands/dcx", func(wr http.ResponseWriter, req *http.Request) {
		var job CommandJob
		if err := json.NewDecoder(req.Body).Decode(&job); err != nil {
			wr.WriteHeader(http.StatusBadRequest); return
		}
		job.Kind = "DCX_DOWNLOAD"
		b, _ := json.Marshal(job)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = w.WriteMessages(ctx, kafka.Message{Value: b})
		cancel()
		wr.WriteHeader(http.StatusAccepted)
	})
	log.Println("command-orchestrator-go on :8082")
	log.Fatal(http.ListenAndServe(":8082", r))
}

func getenv(k, def string) string { if v := os.Getenv(k); v != "" { return v }; return def }
