// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package cluster

import (
	"context"
	"log/slog"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	// selfHealInterval paces the leased-key self-heal and the orphan candidate check.
	selfHealInterval = 5 * time.Minute
	// fullReconcileInterval paces full cache reloads and the full orphan scan; watches keep caches current in between.
	fullReconcileInterval = 30 * time.Minute
	// orphanPruneDelay is the grace an ownerless client gets to reconnect before its routes are removed.
	orphanPruneDelay = 5 * time.Minute
	// orphanCheckInterval is how often due orphan candidates are checked.
	orphanCheckInterval = time.Minute
)

// orphanCandidates holds clients whose owner key was deleted, keyed to when they may be pruned.
type orphanCandidates struct {
	mu  sync.Mutex
	due map[string]time.Time
}

// add records clientID as a candidate at time at, keeping the latest delete.
func (o *orphanCandidates) add(clientID string, at time.Time) {
	o.mu.Lock()
	if o.due == nil {
		o.due = make(map[string]time.Time)
	}
	o.due[clientID] = at
	o.mu.Unlock()
}

// takeDue removes and returns candidates due at now.
func (o *orphanCandidates) takeDue(now time.Time) []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	var ids []string
	for id, at := range o.due {
		if now.Before(at) {
			continue
		}
		ids = append(ids, id)
		delete(o.due, id)
	}
	return ids
}

// noteOwnerDeleted queues clientID for an orphan check once orphanPruneDelay has passed.
func (c *EtcdCluster) noteOwnerDeleted(clientID string) {
	c.orphans.add(clientID, time.Now().Add(orphanPruneDelay))
}

// pruneDueOrphans removes routes of due candidates that still have no owner; only the leader writes.
func (c *EtcdCluster) pruneDueOrphans(now time.Time) {
	ids := c.orphans.takeDue(now)
	if len(ids) == 0 || !c.IsLeader(c.lifecycleCtx) {
		return
	}
	ctx, cancel := context.WithTimeout(c.lifecycleCtx, 30*time.Second)
	defer cancel()
	pruned := 0
	for _, clientID := range ids {
		if c.cachedNoSubscriptions(clientID) {
			continue
		}
		if _, owned := c.cachedSessionOwner(clientID); owned {
			continue
		}
		// Owner is always written before any subscription, so no owner now means no live session.
		resp, err := c.client.Txn(ctx).If(
			clientv3.Compare(clientv3.CreateRevision(sessionOwnerKey(clientID)), "=", 0),
		).Then(clientv3.OpDelete(subscriptionsPrefix + clientID)).Commit()
		if err != nil {
			c.logger.Warn("orphan prune failed", slog.String("client_id", clientID), slog.String("error", err.Error()))
			return
		}
		if resp.Succeeded {
			pruned++
		}
	}
	if pruned > 0 {
		c.logger.Info("pruned subscriptions of clients with no session owner", slog.Int("count", pruned))
	}
}

// cachedSessionOwner reports the watch-cached owner of clientID.
func (c *EtcdCluster) cachedSessionOwner(clientID string) (string, bool) {
	c.ownerCacheMu.RLock()
	defer c.ownerCacheMu.RUnlock()
	owner, ok := c.ownerCache[clientID]
	return owner, ok
}
