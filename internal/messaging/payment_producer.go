package messaging

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"
)

// TopicPaymentCompleted announces that a payment was recorded for an order.
const TopicPaymentCompleted = "payment.completed"

// PaymentCompletedEvent is the message body the restaurant service will read.
type PaymentCompletedEvent struct {
	OrderID      string    `json:"order_id"`
	RestaurantID string    `json:"restaurant_id"`
	AmountPaise  int64     `json:"amount_paise"`
	Status       string    `json:"status"`
	CompletedAt  time.Time `json:"completed_at"`
}

// PaymentProducer writes payment.completed events to Kafka.
type PaymentProducer struct {
	writer *kafka.Writer
}

// NewPaymentProducer builds a producer. brokers is a comma-separated list like "kafka:9094".
func NewPaymentProducer(brokers string) *PaymentProducer {
	return &PaymentProducer{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(strings.Split(brokers, ",")...),
			Topic:        TopicPaymentCompleted,
			Balancer:     &kafka.Hash{}, // same order id -> same partition
			RequiredAcks: kafka.RequireOne,
			WriteTimeout: 2 * time.Second,
		},
	}
}

// PublishPaymentCompleted announces that a payment was recorded.
func (p *PaymentProducer) PublishPaymentCompleted(ctx context.Context, orderID, restaurantID string, amountPaise int64) error {
	body, err := json.Marshal(PaymentCompletedEvent{
		OrderID:      orderID,
		RestaurantID: restaurantID,
		AmountPaise:  amountPaise,
		Status:       "SUCCESS",
		CompletedAt:  time.Now().UTC(),
	})
	if err != nil {
		return err
	}
	return p.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(orderID),
		Value: body,
	})
}

// Close flushes and closes the connection.
func (p *PaymentProducer) Close() error {
	return p.writer.Close()
}
