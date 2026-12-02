package messaging

import "time"

// TopicPaymentFailed announces that a payment was declined for an order.
const TopicPaymentFailed = "payment.failed"

// PaymentFailedEvent is the message body the order service reads to cancel an order.
type PaymentFailedEvent struct {
	OrderID     string    `json:"order_id"`
	AmountPaise int64     `json:"amount_paise"`
	Reason      string    `json:"reason"`
	FailedAt    time.Time `json:"failed_at"`
}
