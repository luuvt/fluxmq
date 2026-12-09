// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	mqttbroker "github.com/absmach/fluxmq/mqtt/broker"
	"github.com/absmach/fluxmq/storage/memory"
)

func TestHandleTrace(t *testing.T) {
	b := mqttbroker.NewBroker(memory.New(), nil)
	t.Cleanup(func() { b.Close() })
	s := &Server{broker: b}

	do := func(method, target, body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		s.handleTrace(rec, httptest.NewRequest(method, target, strings.NewReader(body)))
		return rec
	}

	for body, want := range map[string]int{
		`{"client_id":"c1","duration":"5m"}`:  http.StatusOK,
		`{"client_id":"c1","duration":"bad"}`: http.StatusBadRequest,
		`{"client_id":"","duration":"5m"}`:    http.StatusBadRequest,
		`{`:                                   http.StatusBadRequest,
	} {
		if rec := do(http.MethodPost, "/api/v1/trace", body); rec.Code != want {
			t.Errorf("POST %s: got %d, want %d", body, rec.Code, want)
		}
	}
	if rec := do(http.MethodGet, "/api/v1/trace", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"client_id":"c1"`) {
		t.Errorf("GET: %d %s", rec.Code, rec.Body)
	}
	if rec := do(http.MethodDelete, "/api/v1/trace?client_id=c1", ""); rec.Code != http.StatusNoContent {
		t.Errorf("DELETE: %d", rec.Code)
	}
	if rec := do(http.MethodDelete, "/api/v1/trace?client_id=c1", ""); rec.Code != http.StatusNotFound {
		t.Errorf("second DELETE: %d", rec.Code)
	}
	rec := httptest.NewRecorder()
	(&Server{}).handleTrace(rec, httptest.NewRequest(http.MethodGet, "/api/v1/trace", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("no broker: %d", rec.Code)
	}
}
