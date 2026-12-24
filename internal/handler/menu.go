package handler

import "net/http"

type menuItem struct {
	ItemID         string `json:"item_id"`
	Name           string `json:"name"`
	UnitPricePaise int64  `json:"unit_price_paise"`
}

type menu struct {
	RestaurantID string     `json:"restaurant_id"`
	Name         string     `json:"name"`
	Items        []menuItem `json:"items"`
}

// A hardcoded menu for now. Later this moves to a database.
var menus = map[string]menu{
	"rest-501": {RestaurantID: "rest-501", Name: "Punjabi Dhaba", Items: []menuItem{
		{"item-1", "Paneer Tikka", 25000},
		{"item-2", "Butter Naan", 6000},
		{"item-3", "Dal Makhani", 22000},
		{"item-4", "Masala Chai", 4000},
	}},
}

// GetMenu handles GET /menu/{restaurant_id}.
func (h *OrderHandler) GetMenu(w http.ResponseWriter, r *http.Request) {
	m, ok := menus[r.PathValue("restaurant_id")]
	if !ok {
		writeError(w, http.StatusNotFound, "restaurant not found")
		return
	}
	writeJSON(w, http.StatusOK, m)
}
