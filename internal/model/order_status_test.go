package model

import "testing"

func TestCanTransition(t *testing.T) {
	tests := []struct {
		name string
		from OrderStatus
		to   OrderStatus
		want bool
	}{
		{"placed to confirmed", StatusPlaced, StatusConfirmed, true},
		{"placed to cancelled", StatusPlaced, StatusCancelled, true},
		{"placed to preparing skips a step", StatusPlaced, StatusPreparing, false},
		{"confirmed to preparing", StatusConfirmed, StatusPreparing, true},
		{"preparing to picked up", StatusPreparing, StatusPickedUp, true},
		{"picked up to delivered", StatusPickedUp, StatusDelivered, true},
		{"picked up cannot be cancelled", StatusPickedUp, StatusCancelled, false},
		{"delivered is final", StatusDelivered, StatusPreparing, false},
		{"cancelled is final", StatusCancelled, StatusPlaced, false},
		{"same status is not a transition", StatusPlaced, StatusPlaced, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := CanTransition(tc.from, tc.to)
			if got != tc.want {
				t.Errorf("CanTransition(%s, %s) = %v, want %v", tc.from, tc.to, got, tc.want)
			}
		})
	}
}

func TestCanTransitionAllPairs(t *testing.T) {
	all := []OrderStatus{
		StatusPlaced, StatusConfirmed, StatusPreparing,
		StatusPickedUp, StatusDelivered, StatusCancelled,
	}

	// The business rules, written independently of allowedTransitions.
	allowed := map[[2]OrderStatus]bool{
		{StatusPlaced, StatusConfirmed}:    true,
		{StatusPlaced, StatusCancelled}:    true,
		{StatusConfirmed, StatusPreparing}: true,
		{StatusConfirmed, StatusCancelled}: true,
		{StatusPreparing, StatusPickedUp}:  true,
		{StatusPreparing, StatusCancelled}: true,
		{StatusPickedUp, StatusDelivered}:  true,
	}

	for _, from := range all {
		for _, to := range all {
			want := allowed[[2]OrderStatus{from, to}]
			if got := CanTransition(from, to); got != want {
				t.Errorf("CanTransition(%s, %s) = %v, want %v", from, to, got, want)
			}
		}
	}
}
