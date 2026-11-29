package handler

import (
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// RateLimit allows at most limit requests per window for each client IP.
// If Redis fails, it lets the request through (fail open).
func RateLimit(rdb *redis.Client, limit int64, window time.Duration, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if rdb == nil {
			next(w, r)
			return
		}

		ip, _, err := net.SplitHostPort(r.RemoteAddr)
		if err != nil {
			ip = r.RemoteAddr
		}
		key := "ratelimit:orders:" + ip

		count, err := rdb.Incr(r.Context(), key).Result()
		if err != nil {
			next(w, r) // Redis problem: allow the request.
			return
		}
		if count == 1 {
			rdb.Expire(r.Context(), key, window)
		}

		if count > limit {
			w.Header().Set("Retry-After", strconv.Itoa(int(window.Seconds())))
			writeError(w, http.StatusTooManyRequests, "too many requests, slow down")
			return
		}

		next(w, r)
	}
}
