package handlers

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"

	"github.com/bobbysciacchitano/housecat/internal/notifications"
)

// managementPath is where the emulator's own API is. No bucket's name can start with an underscore.
const managementPath = "_emulator"

// manage is that API, which is JSON, and takes the access key and secret as basic auth. It has no CORS headers, so that no website can
// read it.
func (s *server) manage(q *request) error {
	id, secret, _ := q.r.BasicAuth()
	if subtle.ConstantTimeCompare([]byte(id), []byte(s.Verifier.AccessKeyID))&subtle.ConstantTimeCompare([]byte(secret), []byte(s.Verifier.SecretAccessKey)) != 1 {
		q.w.Header().Set("WWW-Authenticate", `Basic realm="housecat"`)
		return q.problem(http.StatusUnauthorized, "send the access key ID and secret as basic auth")
	}
	call := strings.Split(q.r.Method+"/"+q.key, "/")
	switch {
	case len(call) == 2 && call[0] == http.MethodGet && call[1] == "deliveries":
		return s.listDeliveries(q)
	case len(call) == 3 && call[0] == http.MethodGet && call[1] == "deliveries":
		one, err := s.Deliveries.Delivery(call[2])
		return q.delivery(http.StatusOK, one, err)
	case len(call) == 4 && call[0] == http.MethodPost && call[1] == "deliveries" && call[3] == "replay":
		one, err := s.Deliveries.Replay(call[2])
		return q.delivery(http.StatusAccepted, one, err)
	}
	return q.problem(http.StatusNotFound, "there is GET /_emulator/deliveries, GET /_emulator/deliveries/<id> and POST /_emulator/deliveries/<id>/replay")
}

func (s *server) listDeliveries(q *request) error {
	query := notifications.Query{Limit: 50}
	for name, values := range q.query {
		value := values[0]
		switch name {
		case "status":
			if value != notifications.Pending && value != notifications.Delivered && value != notifications.Failed {
				return q.problem(http.StatusBadRequest, "status must be pending, delivered or failed")
			}
			query.Status = value
		case "bucket":
			query.Bucket = value
		case "event":
			query.Event = value
		case "key":
			query.Key = value
		case "limit":
			n, err := strconv.Atoi(value)
			if err != nil || n < 1 {
				return q.problem(http.StatusBadRequest, "limit must be a whole number, of 1 or more")
			}
			query.Limit = n
		default:
			return q.problem(http.StatusBadRequest, "unknown filter "+name+": there is status, bucket, event, key and limit")
		}
	}
	return q.json(http.StatusOK, map[string]any{"deliveries": s.Deliveries.Deliveries(query)})
}

func (q *request) delivery(status int, one notifications.Delivery, err error) error {
	switch {
	case errors.Is(err, notifications.ErrNoDelivery):
		return q.problem(http.StatusNotFound, err.Error())
	case errors.Is(err, notifications.ErrStopping):
		return q.problem(http.StatusServiceUnavailable, err.Error())
	case err != nil:
		return q.problem(http.StatusConflict, err.Error())
	}
	return q.json(status, one)
}

func (q *request) problem(status int, message string) error {
	return q.json(status, map[string]string{"error": message})
}

func (q *request) json(status int, v any) error {
	q.w.Header().Set("Content-Type", "application/json")
	q.w.WriteHeader(status)
	encoder := json.NewEncoder(q.w)
	encoder.SetIndent("", "  ")
	encoder.SetEscapeHTML(false)
	_ = encoder.Encode(v) // It only fails if the client has gone.
	return nil
}
