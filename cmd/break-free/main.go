package main

import (
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"break-free/internal/outbox"
)

func main() {
	var (
		kafkaBrokers = flag.String("kafka-brokers", "", "Kafka broker addresses (comma-separated)")
		kafkaUser    = flag.String("kafka-user", "", "Kafka SASL username")
		kafkaPass    = flag.String("kafka-pass", "", "Kafka SASL password")
		dbHost       = flag.String("db-host", "localhost", "Database host")
		dbPort       = flag.String("db-port", "5433", "Database port")
		dbName       = flag.String("db-name", "", "Database name")
		dbUser       = flag.String("db-user", "", "Database username")
		dbPass       = flag.String("db-pass", "", "Database password")
		dbSSLMode    = flag.String("db-sslmode", "disable", "Database SSL mode")
	)
	flag.Parse()

	if *kafkaBrokers == "" || *dbName == "" || *dbUser == "" {
		log.Fatal("Required flags: -kafka-brokers, -db-name, -db-user")
	}

	service, err := outbox.NewOutboxService(outbox.OutboxConfig{
		KafkaBrokers: *kafkaBrokers,
		KafkaUser:    *kafkaUser,
		KafkaPass:    *kafkaPass,
		DBHost:       *dbHost,
		DBPort:       *dbPort,
		DBName:       *dbName,
		DBUser:       *dbUser,
		DBPass:       *dbPass,
		DBSSLMode:    *dbSSLMode,
	})
	if err != nil {
		log.Fatalf("Failed to create outbox service: %v", err)
	}

	if err := service.Start(); err != nil {
		log.Fatalf("Failed to start service: %v", err)
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down service...")
	service.Stop()
}
