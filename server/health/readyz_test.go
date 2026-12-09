// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"errors"
	"net/http"
	"testing"

	"github.com/absmach/fluxmq/cluster"
)

type etcdCluster struct {
	mockCluster
	leader bool
}

func (e *etcdCluster) EtcdLeaderKnown() bool { return e.leader }

func threeNodes() []cluster.NodeInfo {
	return []cluster.NodeInfo{{ID: "n1", Healthy: true}, {ID: "n2", Healthy: true}, {ID: "n3", Healthy: true}}
}

func TestLivezIgnoresDependencies(t *testing.T) {
	s := New(Config{}, nil, nil, &mockStore{pingErr: errors.New("disk gone")}, nil)
	rec := doRequest(s.handleLivez, http.MethodGet, "/livez")
	if rec.Code != http.StatusOK {
		t.Fatalf("livez = %d, want 200", rec.Code)
	}
}

func TestReadyzStartupGate(t *testing.T) {
	cl := &etcdCluster{mockCluster: mockCluster{nodeID: "n1", nodes: threeNodes()}}
	leaders := map[string]string{"default": ""}
	s := New(Config{}, newTestBroker(t), cl, &mockStore{}, nil).
		WithRaft(func() map[string]string { return leaders })

	get := func() (int, ReadyResponse) {
		rec := doRequest(s.handleReadyz, http.MethodGet, "/readyz")
		return rec.Code, decodeReady(t, rec)
	}

	if code, r := get(); code != http.StatusServiceUnavailable || r.Checks["etcd"].Status != StatusDown {
		t.Fatalf("no etcd leader at start: code=%d resp=%+v", code, r)
	}
	cl.leader = true
	if code, r := get(); code != http.StatusServiceUnavailable || r.Checks["raft"].Details != "no leader: default" {
		t.Fatalf("no raft leader at start: code=%d resp=%+v", code, r)
	}
	leaders["default"] = "n2"
	if code, r := get(); code != http.StatusOK || r.Mode != ModeNominal {
		t.Fatalf("all up: code=%d resp=%+v", code, r)
	}

	// Quorum lost after startup: degraded, still routable.
	cl.leader = false
	leaders["default"] = ""
	if code, r := get(); code != http.StatusOK || r.Mode != ModeDegraded || r.Checks["etcd"].Status != StatusDown {
		t.Fatalf("quorum lost after ready: code=%d resp=%+v", code, r)
	}
}

func TestReadyzLocalFaultsAlwaysFail(t *testing.T) {
	cl := &etcdCluster{mockCluster: mockCluster{nodeID: "n1", nodes: threeNodes()}, leader: true}
	st := &mockStore{}
	s := New(Config{}, newTestBroker(t), cl, st, nil)

	if rec := doRequest(s.handleReadyz, http.MethodGet, "/readyz"); rec.Code != http.StatusOK {
		t.Fatalf("ready = %d, want 200", rec.Code)
	}
	st.pingErr = errors.New("disk gone")
	rec := doRequest(s.handleReadyz, http.MethodGet, "/readyz")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("storage down after ready = %d, want 503", rec.Code)
	}
	if r := decodeReady(t, rec); r.Details != "storage down" {
		t.Fatalf("details = %q", r.Details)
	}
}

func TestReadyzPeerLossIsDegraded(t *testing.T) {
	nodes := threeNodes()
	nodes[2].Healthy = false
	cl := &etcdCluster{mockCluster: mockCluster{nodeID: "n1", nodes: nodes}, leader: true}
	s := New(Config{}, newTestBroker(t), cl, &mockStore{}, nil)

	rec := doRequest(s.handleReadyz, http.MethodGet, "/readyz")
	r := decodeReady(t, rec)
	if rec.Code != http.StatusOK || r.Mode != ModeDegraded || r.Checks["cluster"].Details != "1/2 peers reachable" {
		t.Fatalf("code=%d resp=%+v", rec.Code, r)
	}
}

func TestReadyzRejectsNonGet(t *testing.T) {
	s := New(Config{}, nil, nil, nil, nil)
	if rec := doRequest(s.handleReadyz, http.MethodPost, "/readyz"); rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST = %d", rec.Code)
	}
}
