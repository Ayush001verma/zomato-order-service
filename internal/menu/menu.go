package menu

// Item is one dish on a restaurant's menu.
type Item struct {
	ItemID         string `json:"item_id"`
	Name           string `json:"name"`
	UnitPricePaise int64  `json:"unit_price_paise"`
}

// Menu is a restaurant's menu.
type Menu struct {
	RestaurantID string `json:"restaurant_id"`
	Name         string `json:"name"`
	Items        []Item `json:"items"`
}

// A hardcoded menu for now. Later this moves to a database.
var menus = map[string]Menu{
	"rest-501": {RestaurantID: "rest-501", Name: "Punjabi Dhaba", Items: []Item{
		{"item-1", "Paneer Tikka", 25000},
		{"item-2", "Butter Naan", 6000},
		{"item-3", "Dal Makhani", 22000},
		{"item-4", "Masala Chai", 4000},
	}},
}

// Get returns a restaurant's menu.
func Get(restaurantID string) (Menu, bool) {
	m, ok := menus[restaurantID]
	return m, ok
}

// Lookup returns one item of a restaurant's menu.
func Lookup(restaurantID, itemID string) (Item, bool) {
	m, ok := menus[restaurantID]
	if !ok {
		return Item{}, false
	}
	for _, it := range m.Items {
		if it.ItemID == itemID {
			return it, true
		}
	}
	return Item{}, false
}
