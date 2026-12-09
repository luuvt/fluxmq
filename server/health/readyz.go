// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package health

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
)

// RaftLeaders returns the known leader ID of each queue raft group; an empty
// ID means the group has no leader. It must not block.
type RaftLeaders func() map[string]string

// etcdLeaderKnower is implemented by clusters backed by an embedded etcd.
type etcdLeaderKnower interface {
	EtcdLeaderKnown() bool
}

// WithRaft adds the queue raft groups to /readyz.
func (s *Server) WithRaft(leaders RaftLeaders) *Server {
	s.raftLeaders = leaders
	return s
}

// handleLivez answers whether the process is alive. It checks nothing else, so
// a storage or cluster outage never makes the kubelet restart the pod.
func (s *Server) handleLivez(w http.ResponseWriter, r *http.Request) {
	s.handleHealth(w, r)
}

// handleReadyz answers whether this node should take traffic.
//
// Local faults (broker, storage, cluster membership) always fail it. Cluster
// quorum (etcd leader, raft group leaders) gates only startup: until the node
// has seen them once it is not ready, so a rolling restart waits for it to
// rejoin. A later quorum loss affects every node alike, so it reports
// degraded with 200 rather than pulling all endpoints at once.
func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	checks := make(map[string]*CheckResult, 5)
	var localDown, quorumDown []string

	if s.broker == nil {
		checks["broker"] = &CheckResult{Status: StatusDown, Details: detailNotInit}
		localDown = append(localDown, "broker")
	} else {
		checks["broker"] = &CheckResult{Status: StatusUp}
	}

	switch {
	case s.store == nil:
		checks["storage"] = &CheckResult{Status: StatusDown, Details: detailNotInit}
		localDown = append(localDown, "storage")
	default:
		if err := s.store.Ping(); err != nil {
			checks["storage"] = &CheckResult{Status: StatusDown, Details: err.Error()}
			localDown = append(localDown, "storage")
		} else {
			checks["storage"] = &CheckResult{Status: StatusUp}
		}
	}

	degraded := false
	if s.clusterEnabled() {
		nodeID := s.cluster.NodeID()
		if nodeID == "" {
			checks["cluster"] = &CheckResult{Status: StatusDown, Details: detailNotInit}
			localDown = append(localDown, "cluster")
		} else {
			total, healthy := countPeers(nodeID, s.cluster.Nodes())
			checks["cluster"] = &CheckResult{Status: StatusUp}
			if total > 0 && healthy < total {
				degraded = true
				checks["cluster"].Details = fmt.Sprintf("%d/%d peers reachable", healthy, total)
			}
		}
		if ek, ok := s.cluster.(etcdLeaderKnower); ok {
			if ek.EtcdLeaderKnown() {
				checks["etcd"] = &CheckResult{Status: StatusUp}
			} else {
				checks["etcd"] = &CheckResult{Status: StatusDown, Details: "no etcd leader"}
				quorumDown = append(quorumDown, "etcd")
			}
		}
	}

	if s.raftLeaders != nil {
		var leaderless []string
		for group, leader := range s.raftLeaders() {
			if leader == "" {
				leaderless = append(leaderless, group)
			}
		}
		if len(leaderless) == 0 {
			checks["raft"] = &CheckResult{Status: StatusUp}
		} else {
			sort.Strings(leaderless)
			checks["raft"] = &CheckResult{Status: StatusDown, Details: "no leader: " + strings.Join(leaderless, ",")}
			quorumDown = append(quorumDown, "raft")
		}
	}

	resp := ReadyResponse{Status: "ready", Mode: ModeNominal, Checks: checks}
	status := http.StatusOK
	switch {
	case len(localDown) > 0:
		resp = ReadyResponse{Status: statusNotReady, Details: strings.Join(localDown, ",") + " down", Checks: checks}
		status = http.StatusServiceUnavailable
	case len(quorumDown) > 0 && !s.everReady.Load():
		resp = ReadyResponse{Status: statusNotReady, Details: "waiting for " + strings.Join(quorumDown, ","), Checks: checks}
		status = http.StatusServiceUnavailable
	case len(quorumDown) > 0 || degraded:
		resp.Mode = ModeDegraded
	}
	if status == http.StatusOK && len(quorumDown) == 0 {
		s.everReady.Store(true)
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(resp) //nolint:errcheck,errchkjson // HTTP response write; client disconnect is non-fatal
}
