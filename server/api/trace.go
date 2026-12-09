// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	mqttbroker "github.com/absmach/fluxmq/mqtt/broker"
)

type traceRequest struct {
	ClientID string `json:"client_id"`
	Duration string `json:"duration"` // Go duration, e.g. "5m"; capped at 30m
}

type traceEntry struct {
	ClientID string    `json:"client_id"`
	Until    time.Time `json:"until"`
}

// handleTrace logs one MQTT client's packets on this node: GET lists traces,
// POST {client_id, duration} starts or extends one, DELETE ?client_id= ends it.
func (s *Server) handleTrace(w http.ResponseWriter, r *http.Request) {
	if s.broker == nil {
		writeTraceError(w, http.StatusServiceUnavailable, "mqtt broker not configured")
		return
	}
	switch r.Method {
	case http.MethodGet:
		traces := s.broker.Traces()
		out := make([]traceEntry, 0, len(traces))
		for id, until := range traces {
			out = append(out, traceEntry{ClientID: id, Until: until})
		}
		writeJSON(w, http.StatusOK, out)
	case http.MethodPost:
		var req traceRequest
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
			writeTraceError(w, http.StatusBadRequest, "invalid body: "+err.Error())
			return
		}
		d, err := time.ParseDuration(req.Duration)
		if err != nil {
			writeTraceError(w, http.StatusBadRequest, "invalid duration: "+err.Error())
			return
		}
		until, err := s.broker.StartTrace(req.ClientID, d)
		switch {
		case errors.Is(err, mqttbroker.ErrTooManyTraces):
			writeTraceError(w, http.StatusTooManyRequests, err.Error())
		case err != nil:
			writeTraceError(w, http.StatusBadRequest, err.Error())
		default:
			writeJSON(w, http.StatusOK, traceEntry{ClientID: req.ClientID, Until: until})
		}
	case http.MethodDelete:
		id := r.URL.Query().Get("client_id")
		if !s.broker.StopTrace(id) {
			writeTraceError(w, http.StatusNotFound, "no trace for client")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func writeTraceError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
