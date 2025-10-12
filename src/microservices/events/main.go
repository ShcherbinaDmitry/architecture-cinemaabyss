package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"

	kafka "github.com/segmentio/kafka-go"
)

type Event struct {
	Id        string      `json:"id"`
	EventType string      `json:"type"`
	Timestamp string      `json:"timestamp"`
	Payload   interface{} `json:"payload"`
}

type MovieEvent struct {
	MovieId     int      `json:"movie_id"`
	Title       string   `json:"title"`
	Action      string   `json:"action"`
	UserId      int      `json:"user_id"`
	Rating      float64  `json:"rating"`
	Genres      []string `json:"genres"`
	Description string   `json:"description"`
}

type UserEvent struct {
	UserId    int    `json:"user_id"`
	Username  string `json:"username"`
	Email     string `json:"email"`
	Action    string `json:"action"`
	Timestamp string `json:"timestamp"`
}

type PaymentEvent struct {
	PaymentId  int     `json:"payment_id"`
	UserId     int     `json:"user_id"`
	Amount     float64 `json:"amount"`
	Status     string  `json:"status"`
	Timestamp  string  `json:"timestamp"`
	MethodType string  `json:"method_type"`
}

type EventResponse struct {
	Status    string `json:"status"`
	Partition int    `json:"partition"`
	Offset    int    `json:"offset"`
	Event     Event  `json:"event"`
}

const (
	movieTopic   = "movie-events"
	userTopic    = "user-events"
	paymentTopic = "payment-events"
)

var (
	kafkaWriter *kafka.Writer
)

func main() {
	kafkaUrl := getEnv("KAFKA_BROKERS", "localhost:9092")
	// Setup kafka publisher
	kafkaWriter = &kafka.Writer{
		Addr:     kafka.TCP(kafkaUrl),
		Balancer: &kafka.LeastBytes{},
	}
	defer func() {
		err := kafkaWriter.Close()
		if err != nil {
			log.Fatal(err)
		}
	}()

	// Read messages
	movieReader := handleTopicEvents(kafkaUrl, movieTopic)
	defer func() {
		err := movieReader.Close()
		if err != nil {
			log.Fatal(err)
		}
	}()
	userReader := handleTopicEvents(kafkaUrl, userTopic)
	defer func() {
		err := userReader.Close()
		if err != nil {
			log.Fatal(err)
		}
	}()
	paymentReader := handleTopicEvents(kafkaUrl, paymentTopic)
	defer func() {
		err := paymentReader.Close()
		if err != nil {
			log.Fatal(err)
		}
	}()

	// Add handlers
	http.HandleFunc("/api/events/health", healthHandler)
	http.HandleFunc("/api/events/movie", movieEventHandler)
	http.HandleFunc("/api/events/user", userEventHandler)
	http.HandleFunc("/api/events/payment", paymentEventHandler)

	// Start server
	port := getEnv("PORT", "8082")
	log.Printf("Starting events microservice on port %s", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}

func handleTopicEvents(url, topic string) *kafka.Reader {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{url},
		Topic:   topic,
	})

	go func() {
		for {
			msg, err := reader.ReadMessage(context.Background())
			if err != nil {
				log.Println(err)
				break
			}
			log.Println(topic, "event", "key: ", string(msg.Key), "value: ", string(msg.Value))
		}
	}()

	return reader
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func healthHandler(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]bool{"status": true})
}

func movieEventHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	data, err := io.ReadAll(r.Body)
	defer func() {
		err := r.Body.Close()
		if err != nil {
			log.Println(err)
		}
	}()

	if err != nil {
		log.Println(err)
		writeError(w, http.StatusInternalServerError, "internal server error")
		return
	}

	var movieEvent MovieEvent
	if err := json.Unmarshal(data, &movieEvent); err != nil {
		log.Println(err)
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}

	err = sendEvent(movieEvent, movieTopic, strconv.Itoa(movieEvent.MovieId))

	if err != nil {
		log.Println(err)
		writeError(w, http.StatusInternalServerError, "failed to publish event")
		return
	}

	res := EventResponse{
		Status:    "success",
		Partition: 0,
		Offset:    0,
		Event: Event{
			Id:        strconv.Itoa(movieEvent.MovieId),
			EventType: "movie",
			Timestamp: time.Now().Format("2006-01-02 15:04:05"),
			Payload:   movieEvent,
		},
	}
	writeJSON(w, http.StatusCreated, res)
}

func userEventHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	data, err := io.ReadAll(r.Body)
	defer func() {
		err := r.Body.Close()
		if err != nil {
			log.Println(err)
		}
	}()

	if err != nil {
		log.Println(err)
		writeError(w, http.StatusInternalServerError, "internal server error")
		return
	}

	var userEvent UserEvent
	if err := json.Unmarshal(data, &userEvent); err != nil {
		log.Println(err)
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}

	err = sendEvent(userEvent, userTopic, strconv.Itoa(userEvent.UserId))
	if err != nil {
		log.Println(err)
		writeError(w, http.StatusInternalServerError, "failed to publish event")
		return
	}

	res := EventResponse{
		Status:    "success",
		Partition: 0,
		Offset:    0,
		Event: Event{
			Id:        strconv.Itoa(userEvent.UserId),
			EventType: "user",
			Timestamp: time.Now().Format("2006-01-02 15:04:05"),
			Payload:   userEvent,
		},
	}
	writeJSON(w, http.StatusCreated, res)
}

func paymentEventHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	data, err := io.ReadAll(r.Body)
	defer func() {
		err := r.Body.Close()
		if err != nil {
			log.Println(err)
		}
	}()

	if err != nil {
		log.Println(err)
		writeError(w, http.StatusInternalServerError, "internal server error")
		return
	}

	var paymentEvent PaymentEvent
	if err := json.Unmarshal(data, &paymentEvent); err != nil {
		log.Println(err)
		writeError(w, http.StatusBadRequest, "invalid JSON")
		return
	}

	err = sendEvent(paymentEvent, paymentTopic, strconv.Itoa(paymentEvent.PaymentId))
	if err != nil {
		log.Println(err)
		writeError(w, http.StatusInternalServerError, "failed to publish event")
		return
	}

	res := EventResponse{
		Status:    "success",
		Partition: 0,
		Offset:    0,
		Event: Event{
			Id:        strconv.Itoa(paymentEvent.PaymentId),
			EventType: "payment",
			Timestamp: time.Now().Format("2006-01-02 15:04:05"),
			Payload:   paymentEvent,
		},
	}
	writeJSON(w, http.StatusCreated, res)
}

// getEnv gets an environment variable or returns a default value
func getEnv(key, defaultValue string) string {
	value := os.Getenv(key)
	if value == "" {
		return defaultValue
	}
	return value
}

func sendEvent[T any](eventPayload T, topic, key string) error {
	data, err := json.Marshal(eventPayload)
	if err != nil {
		return fmt.Errorf("marshal error: %w", err)
	}

	err = kafkaWriter.WriteMessages(context.Background(), kafka.Message{
		Topic: topic,
		Key:   []byte(key),
		Value: data,
	})
	if err != nil {
		return fmt.Errorf("write error: %w", err)
	}

	return nil
}
