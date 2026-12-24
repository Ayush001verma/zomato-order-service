package service

import (
	"errors"
	"strings"
	"testing"

	"github.com/Ayush001verma/zomato-order-service/internal/model"
)

// validRequest returns a request that passes validation.
func validRequest() model.CreateOrderRequest {
	return model.CreateOrderRequest{
		CustomerID:   "cust-1",
		RestaurantID: "rest-1",
		Items: []model.CreateOrderItem{
			{ItemID: "item-1", Name: "Paneer Tikka", Quantity: 2, UnitPricePaise: 25000},
		},
	}
}

func TestValidateCreateRequest(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(r *model.CreateOrderRequest)
		wantErr bool
	}{
		{"valid request", func(r *model.CreateOrderRequest) {}, false},
		{"free item is allowed", func(r *model.CreateOrderRequest) { r.Items[0].UnitPricePaise = 0 }, false},
		{"missing customer", func(r *model.CreateOrderRequest) { r.CustomerID = "" }, true},
		{"blank customer", func(r *model.CreateOrderRequest) { r.CustomerID = "   " }, true},
		{"missing restaurant", func(r *model.CreateOrderRequest) { r.RestaurantID = "" }, true},
		{"no items", func(r *model.CreateOrderRequest) { r.Items = nil }, true},
		{"too many items", func(r *model.CreateOrderRequest) {
			r.Items = make([]model.CreateOrderItem, maxItemsPerOrder+1)
			for i := range r.Items {
				r.Items[i] = model.CreateOrderItem{ItemID: "i", Name: "n", Quantity: 1, UnitPricePaise: 100}
			}
		}, true},
		{"missing item id", func(r *model.CreateOrderRequest) { r.Items[0].ItemID = "" }, true},
		{"blank item name", func(r *model.CreateOrderRequest) { r.Items[0].Name = "  " }, true},
		{"zero quantity", func(r *model.CreateOrderRequest) { r.Items[0].Quantity = 0 }, true},
		{"quantity above max", func(r *model.CreateOrderRequest) { r.Items[0].Quantity = maxQuantity + 1 }, true},
		{"negative price", func(r *model.CreateOrderRequest) { r.Items[0].UnitPricePaise = -1 }, true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := validRequest()
			tc.mutate(&req)
			err := validateCreateRequest(req)

			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected an error, got nil")
				}
				if !errors.Is(err, ErrValidation) {
					t.Errorf("error should wrap ErrValidation, got: %v", err)
				}
				if strings.TrimSpace(err.Error()) == "" {
					t.Errorf("error message is empty")
				}
				return
			}
			if err != nil {
				t.Fatalf("expected no error, got: %v", err)
			}
		})
	}
}

func TestCalculateTotal(t *testing.T) {
	tests := []struct {
		name  string
		items []model.CreateOrderItem
		want  int64
	}{
		{"no items", nil, 0},
		{"one item", []model.CreateOrderItem{{Quantity: 2, UnitPricePaise: 25000}}, 50000},
		{"two items", []model.CreateOrderItem{
			{Quantity: 2, UnitPricePaise: 25000},
			{Quantity: 3, UnitPricePaise: 6000},
		}, 68000},
		{"free item adds nothing", []model.CreateOrderItem{
			{Quantity: 5, UnitPricePaise: 0},
			{Quantity: 1, UnitPricePaise: 100},
		}, 100},
		{"large values do not overflow int32", []model.CreateOrderItem{
			{Quantity: 1000, UnitPricePaise: 5_000_000},
		}, 5_000_000_000},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := calculateTotal(tc.items); got != tc.want {
				t.Errorf("calculateTotal() = %d, want %d", got, tc.want)
			}
		})
	}
}

func TestApplyMenuPrices(t *testing.T) {
	t.Run("client price and name are overwritten", func(t *testing.T) {
		items := []model.CreateOrderItem{{ItemID: "item-1", Name: "Hacked", Quantity: 2, UnitPricePaise: 1}}
		got, err := applyMenuPrices("rest-501", items)
		if err != nil {
			t.Fatal(err)
		}
		if got[0].UnitPricePaise != 25000 || got[0].Name != "Paneer Tikka" || got[0].Quantity != 2 {
			t.Errorf("unexpected item: %+v", got[0])
		}
		if items[0].UnitPricePaise != 1 {
			t.Errorf("input slice must not be modified")
		}
	})
	t.Run("unknown item is rejected", func(t *testing.T) {
		_, err := applyMenuPrices("rest-501", []model.CreateOrderItem{{ItemID: "item-99", Quantity: 1}})
		if !errors.Is(err, ErrValidation) {
			t.Errorf("err = %v, want ErrValidation", err)
		}
	})
	t.Run("unknown restaurant is rejected", func(t *testing.T) {
		_, err := applyMenuPrices("rest-nope", []model.CreateOrderItem{{ItemID: "item-1", Quantity: 1}})
		if !errors.Is(err, ErrValidation) {
			t.Errorf("err = %v, want ErrValidation", err)
		}
	})
}
