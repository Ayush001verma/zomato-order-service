package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"strings"

	"github.com/segmentio/kafka-go"
)

func main() {
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		brokers = "localhost:9092"
	}
	groupID := os.Getenv("GROUP_ID")
	if groupID == "" {
		groupID = "debug-consumer"
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     strings.Split(brokers, ","),
		GroupID:     groupID,
		Topic:       "order.placed",
		StartOffset: kafka.FirstOffset, // used only when the group has no saved offset yet
	})
	defer reader.Close()

	// Ctrl+C cancels this context, which makes ReadMessage return.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	log.Printf("consumer started: group=%s brokers=%s", groupID, brokers)

	for {
		msg, err := reader.ReadMessage(ctx)
		if err != nil {
			log.Printf("stopping: %v", err)
			return
		}
		log.Printf("partition=%d offset=%d key=%s value=%s",
			msg.Partition, msg.Offset, string(msg.Key), string(msg.Value))
	}
}
