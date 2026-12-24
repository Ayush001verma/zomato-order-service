package messaging

import (
	"encoding/json"
	"reflect"
	"sort"
	"testing"
	"time"
)

func jsonKeys(t *testing.T, v any) []string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func TestEventContracts(t *testing.T) {
	now := time.Now()
	tests := []struct {
		name string
		v    any
		want []string
	}{
		{"order.placed", OrderPlacedEvent{}, []string{"customer_id", "order_id", "placed_at", "restaurant_id", "total_amount_paise"}},
		{"order.status_changed", OrderStatusChangedEvent{}, []string{"changed_at", "order_id", "previous_status", "status"}},
		{"payment.completed", PaymentCompletedEvent{CompletedAt: now}, []string{"amount_paise", "completed_at", "order_id", "restaurant_id", "status"}},
		{"payment.failed", PaymentFailedEvent{FailedAt: now}, []string{"amount_paise", "failed_at", "order_id", "reason"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := jsonKeys(t, tc.v); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("fields = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestOldPaymentEventDecodesWithEmptyRestaurant(t *testing.T) {
	old := `{"order_id":"o1","amount_paise":100,"status":"SUCCESS"}`
	var e PaymentCompletedEvent
	if err := json.Unmarshal([]byte(old), &e); err != nil {
		t.Fatal(err)
	}
	if e.RestaurantID != "" || e.OrderID != "o1" {
		t.Errorf("unexpected decode: %+v", e)
	}
}
