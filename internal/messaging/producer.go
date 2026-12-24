package messaging

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/Ayush001verma/zomato-order-service/internal/model"
)

// TopicOrderPlaced is the topic that announces a newly placed order.
const TopicOrderPlaced = "order.placed"

// TopicOrderStatusChanged announces a transition to a new order status.
const TopicOrderStatusChanged = "order.status_changed"

// OrderPlacedEvent is the message body other services will read.
type OrderPlacedEvent struct {
	OrderID          string    `json:"order_id"`
	CustomerID       string    `json:"customer_id"`
	RestaurantID     string    `json:"restaurant_id"`
	TotalAmountPaise int64     `json:"total_amount_paise"`
	PlacedAt         time.Time `json:"placed_at"`
}

// OrderStatusChangedEvent describes a transition between order statuses.
type OrderStatusChangedEvent struct {
	OrderID        string    `json:"order_id"`
	PreviousStatus string    `json:"previous_status"`
	Status         string    `json:"status"`
	ChangedAt      time.Time `json:"changed_at"`
}

// Producer writes events to Kafka.
type Producer struct {
	writer *kafka.Writer
}

// NewProducer builds a producer. brokers is a comma-separated list like "kafka:9094".
func NewProducer(brokers string) *Producer {
	return &Producer{
		writer: &kafka.Writer{
			Addr:         kafka.TCP(strings.Split(brokers, ",")...),
			Topic:        TopicOrderPlaced,
			Balancer:     &kafka.Hash{}, // same key -> same partition
			RequiredAcks: kafka.RequireOne,
			WriteTimeout: 2 * time.Second,
		},
	}
}

// PublishOrderPlaced announces that an order was placed.
func (p *Producer) PublishOrderPlaced(ctx context.Context, o *model.Order) error {
	body, err := json.Marshal(OrderPlacedEvent{
		OrderID:          o.ID,
		CustomerID:       o.CustomerID,
		RestaurantID:     o.RestaurantID,
		TotalAmountPaise: o.TotalAmountPaise,
		PlacedAt:         o.CreatedAt,
	})
	if err != nil {
		return err
	}
	return p.writer.WriteMessages(ctx, kafka.Message{
		Key:   []byte(o.ID), // keeps all events of one order in one partition
		Value: body,
	})
}

// Close flushes and closes the connection.
func (p *Producer) Close() error {
	return p.writer.Close()
}
