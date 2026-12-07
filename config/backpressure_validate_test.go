// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestValidateBackpressureLimits(t *testing.T) {
	for _, tc := range []struct {
		name    string
		set     func(*Config)
		wantErr string
	}{
		{name: "defaults", set: func(*Config) {}},
		{name: "slow consumer 30s", set: func(c *Config) { c.Session.SlowConsumerTimeout = 30 * time.Second }},
		{name: "slow consumer negative", set: func(c *Config) { c.Session.SlowConsumerTimeout = -time.Second }, wantErr: "session.slow_consumer_timeout"},
		{name: "slow consumer below 1s", set: func(c *Config) { c.Session.SlowConsumerTimeout = 100 * time.Millisecond }, wantErr: "session.slow_consumer_timeout"},
		{name: "watermark high only", set: func(c *Config) { c.Server.MemoryHighWatermark = 0.85 }},
		{name: "watermark both", set: func(c *Config) { c.Server.MemoryHighWatermark = 0.85; c.Server.MemoryLowWatermark = 0.75 }},
		{name: "watermark high >= 1", set: func(c *Config) { c.Server.MemoryHighWatermark = 1 }, wantErr: "server.memory_high_watermark"},
		{name: "watermark low only", set: func(c *Config) { c.Server.MemoryLowWatermark = 0.7 }, wantErr: "server.memory_high_watermark"},
		{name: "watermark low >= high", set: func(c *Config) { c.Server.MemoryHighWatermark = 0.8; c.Server.MemoryLowWatermark = 0.8 }, wantErr: "server.memory_low_watermark"},
		{name: "max expiry above default", set: func(c *Config) { c.Session.MaxExpiryInterval = 3600 }},
		{name: "max expiry below default", set: func(c *Config) { c.Session.MaxExpiryInterval = 60 }, wantErr: "session.default_expiry_interval"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Default()
			tc.set(cfg)
			err := cfg.Validate()
			if tc.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tc.wantErr)
		})
	}
}
