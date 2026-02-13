package outbox

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/IBM/sarama"
	_ "github.com/lib/pq"
)

type OutboxConfig struct {
	KafkaBrokers string
	KafkaUser    string
	KafkaPass    string
	DBHost       string
	DBPort       string
	DBName       string
	DBUser       string
	DBPass       string
	DBSSLMode    string
}

type OutboxEvent struct {
	ID        int64     `json:"id"`
	Payload   string    `json:"payload"`
	Topic     string    `json:"topic"`
	Key       string    `json:"key"`
	Headers   string    `json:"headers"`
	CreatedAt time.Time `json:"created_at"`
	Processed bool      `json:"processed"`
}

type OutboxService struct {
	config   OutboxConfig
	db       *sql.DB
	producer sarama.SyncProducer
	done     chan bool
}

func NewOutboxService(config OutboxConfig) (*OutboxService, error) {
	service := &OutboxService{
		config: config,
		done:   make(chan bool),
	}

	if err := service.connectDB(); err != nil {
		return nil, fmt.Errorf("failed to connect to database: %w", err)
	}

	if err := service.createTables(); err != nil {
		return nil, fmt.Errorf("failed to create tables: %w", err)
	}

	if err := service.connectKafka(); err != nil {
		return nil, fmt.Errorf("failed to connect to Kafka: %w", err)
	}

	return service, nil
}

func (s *OutboxService) connectDB() error {
	dsn := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=%s",
		s.config.DBHost, s.config.DBPort, s.config.DBUser, s.config.DBPass,
		s.config.DBName, s.config.DBSSLMode)

	var err error
	s.db, err = sql.Open("postgres", dsn)
	if err != nil {
		return err
	}

	return s.db.Ping()
}

func (s *OutboxService) createTables() error {
	log.Println("Creating outbox table...")
	
	query := `
	CREATE TABLE IF NOT EXISTS break_free_outbox (
		id BIGSERIAL PRIMARY KEY,
		payload TEXT NOT NULL,
		topic VARCHAR(255) NOT NULL,
		key VARCHAR(255),
		headers JSONB,
		created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
		processed BOOLEAN DEFAULT FALSE,
		processed_at TIMESTAMP,
		retry_count INTEGER DEFAULT 0
	);

	CREATE INDEX IF NOT EXISTS idx_outbox_unprocessed ON break_free_outbox (processed, created_at);
	CREATE INDEX IF NOT EXISTS idx_outbox_topic ON break_free_outbox (topic);
	`

	_, err := s.db.Exec(query)
	if err != nil {
		return err
	}
	
	log.Println("Outbox table created successfully")
	return nil
}

func (s *OutboxService) connectKafka() error {
	config := sarama.NewConfig()
	config.Producer.Return.Successes = true
	config.Producer.RequiredAcks = sarama.WaitForAll
	config.Producer.Retry.Max = 3

	if s.config.KafkaUser != "" && s.config.KafkaPass != "" {
		config.Net.SASL.Enable = true
		config.Net.SASL.User = s.config.KafkaUser
		config.Net.SASL.Password = s.config.KafkaPass
		config.Net.SASL.Mechanism = sarama.SASLTypePlaintext
	}

	brokers := []string{s.config.KafkaBrokers}
	var err error
	s.producer, err = sarama.NewSyncProducer(brokers, config)
	return err
}

func (s *OutboxService) Start() error {
	log.Println("Starting outbox service...")
	log.Println("Service ready - monitoring outbox table every 5 seconds")
	go s.processOutboxEvents()
	return nil
}

func (s *OutboxService) Stop() {
	close(s.done)
	if s.producer != nil {
		s.producer.Close()
	}
	if s.db != nil {
		s.db.Close()
	}
}

func (s *OutboxService) processOutboxEvents() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.done:
			return
		case <-ticker.C:
			if err := s.processUnprocessedEvents(); err != nil {
				log.Printf("Error processing events: %v", err)
			}
		}
	}
}

func (s *OutboxService) processUnprocessedEvents() error {
	query := `
	SELECT id, payload, topic, key, headers, created_at 
	FROM break_free_outbox 
	WHERE processed = FALSE 
	ORDER BY created_at ASC 
	LIMIT 100`

	rows, err := s.db.Query(query)
	if err != nil {
		return err
	}
	defer rows.Close()

	var events []OutboxEvent
	for rows.Next() {
		var event OutboxEvent
		var headers sql.NullString
		var key sql.NullString

		err := rows.Scan(&event.ID, &event.Payload, &event.Topic, &key, &headers, &event.CreatedAt)
		if err != nil {
			log.Printf("Error scanning row: %v", err)
			continue
		}

		if key.Valid {
			event.Key = key.String
		}
		if headers.Valid {
			event.Headers = headers.String
		}

		events = append(events, event)
	}

	for _, event := range events {
		if err := s.publishEvent(event); err != nil {
			log.Printf("Failed to publish event %d: %v", event.ID, err)
			s.incrementRetryCount(event.ID)
		} else {
			s.markAsProcessed(event.ID)
			log.Printf("Successfully published event %d to topic %s", event.ID, event.Topic)
		}
	}

	return nil
}

func (s *OutboxService) publishEvent(event OutboxEvent) error {
	message := &sarama.ProducerMessage{
		Topic: event.Topic,
		Value: sarama.StringEncoder(event.Payload),
	}

	if event.Key != "" {
		message.Key = sarama.StringEncoder(event.Key)
	}

	if event.Headers != "" {
		var headers map[string]string
		if err := json.Unmarshal([]byte(event.Headers), &headers); err == nil {
			for k, v := range headers {
				message.Headers = append(message.Headers, sarama.RecordHeader{
					Key:   []byte(k),
					Value: []byte(v),
				})
			}
		}
	}

	_, _, err := s.producer.SendMessage(message)
	return err
}

func (s *OutboxService) markAsProcessed(id int64) error {
	query := `UPDATE break_free_outbox SET processed = TRUE, processed_at = CURRENT_TIMESTAMP WHERE id = $1`
	_, err := s.db.Exec(query, id)
	return err
}

func (s *OutboxService) incrementRetryCount(id int64) error {
	query := `UPDATE break_free_outbox SET retry_count = retry_count + 1 WHERE id = $1`
	_, err := s.db.Exec(query, id)
	return err
}