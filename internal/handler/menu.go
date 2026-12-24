package handler

import (
	"net/http"

	"github.com/Ayush001verma/zomato-order-service/internal/menu"
)

// GetMenu handles GET /menu/{restaurant_id}.
func (h *OrderHandler) GetMenu(w http.ResponseWriter, r *http.Request) {
	m, ok := menu.Get(r.PathValue("restaurant_id"))
	if !ok {
		writeError(w, http.StatusNotFound, "restaurant not found")
		return
	}
	writeJSON(w, http.StatusOK, m)
}
