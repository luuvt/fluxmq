// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

// Command fqtest publishes numbered messages to a queue and consumes them
// from a stream consumer group over AMQP 0.9.1, writing one JSON line per
// delivery, so the chaos scripts can count loss and duplicates.
package main

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	fluxamqp "github.com/absmach/fluxmq/client/amqp"
	amqp091 "github.com/rabbitmq/amqp091-go"
)

type payload struct {
	Seq int    `json:"seq"`
	Tag string `json:"tag"`
	At  int64  `json:"at"`
	Pad string `json:"pad,omitempty"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: fqtest pub|sub [flags]")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "pub":
		pub(os.Args[2:])
	case "sub":
		sub(os.Args[2:])
	default:
		fmt.Fprintln(os.Stderr, "unknown command", os.Args[1])
		os.Exit(2)
	}
}

func connect(addr, name string) *fluxamqp.Client {
	opts := fluxamqp.NewOptions().SetURL("amqp://guest:guest@" + addr + "/").
		SetConnectionName(name).SetAutoReconnect(true).
		SetOnConnectionLost(func(err error) { logf("conn lost: %v", err) }).
		SetOnConnect(func() { logf("connected %s", addr) })
	c, err := fluxamqp.New(opts)
	must(err)
	must(c.Connect())
	return c
}

func pub(args []string) {
	fs := flag.NewFlagSet("pub", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:41682", "broker AMQP address")
	topic := fs.String("topic", "$queue/replication/group/create", "routing key")
	n := fs.Int("n", 100, "messages to publish")
	start := fs.Int("start", 1, "first sequence number")
	interval := fs.Duration("interval", 10*time.Millisecond, "pause between messages")
	confirm := fs.Bool("confirm", false, "wait for a publisher confirm per message")
	timeout := fs.Duration("timeout", 5*time.Second, "confirm timeout")
	tag := fs.String("tag", "t", "tag written into each payload")
	size := fs.Int("size", 0, "pad payload to about this many bytes")
	quiet := fs.Bool("q", false, "no per-message error log")
	random := fs.Bool("rand", false, "random (incompressible) padding")
	_ = fs.Parse(args)

	pad := strings.Repeat("x", *size)
	var send func([]byte) error
	if *confirm {
		cp := &confirmPublisher{addr: *addr, timeout: *timeout}
		defer cp.close()
		send = func(b []byte) error { return cp.publish(*topic, b) }
	} else {
		c := connect(*addr, "fqtest-pub")
		defer c.Close()
		send = func(b []byte) error { return c.Publish(*topic, b) }
	}

	var ok, fail int
	var failed []int
	for i := *start; i < *start+*n; i++ {
		if *random && *size > 0 {
			buf := make([]byte, *size*3/4)
			_, _ = rand.Read(buf)
			pad = base64.StdEncoding.EncodeToString(buf)
		}
		b, err := json.Marshal(payload{Seq: i, Tag: *tag, At: time.Now().UnixMilli(), Pad: pad})
		must(err)
		if err := send(b); err != nil {
			fail++
			failed = append(failed, i)
			if !*quiet {
				logf("publish seq=%d err=%v", i, err)
			}
		} else {
			ok++
		}
		if *interval > 0 {
			time.Sleep(*interval)
		}
	}
	// The full failed list: the checker derives the confirmed set from it.
	fmt.Printf("PUB ok=%d fail=%d failed=%v\n", ok, fail, failed)
}

// confirmPublisher publishes on a raw amqp091 channel in confirm mode and
// redials after any failure, so a broker restart costs only the messages
// published while it is down.
type confirmPublisher struct {
	addr     string
	timeout  time.Duration
	conn     *amqp091.Connection
	ch       *amqp091.Channel
	confirms chan amqp091.Confirmation
}

func (p *confirmPublisher) dial() error {
	conn, err := amqp091.Dial("amqp://guest:guest@" + p.addr + "/")
	if err != nil {
		return err
	}
	ch, err := conn.Channel()
	if err == nil {
		err = ch.Confirm(false)
	}
	if err != nil {
		conn.Close()
		return err
	}
	p.conn, p.ch = conn, ch
	p.confirms = ch.NotifyPublish(make(chan amqp091.Confirmation, 1))
	logf("confirm channel connected %s", p.addr)
	return nil
}

func (p *confirmPublisher) close() {
	if p.conn != nil {
		p.conn.Close()
	}
	p.conn, p.ch = nil, nil
}

func (p *confirmPublisher) publish(topic string, body []byte) error {
	if p.ch == nil {
		if err := p.dial(); err != nil {
			return err
		}
	}
	err := p.ch.Publish("", topic, false, false, amqp091.Publishing{Body: body, Timestamp: time.Now()})
	if err == nil {
		select {
		case cf, ok := <-p.confirms:
			if !ok {
				err = errors.New("channel closed before confirm")
			} else if !cf.Ack {
				return errors.New("nack")
			}
		case <-time.After(p.timeout):
			err = errors.New("confirm timeout")
		}
	}
	if err != nil {
		p.close() // a late confirm must not be read as the next message's
	}
	return err
}

func sub(args []string) {
	fs := flag.NewFlagSet("sub", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:41682", "broker AMQP address")
	queue := fs.String("queue", "replication", "queue name")
	filter := fs.String("filter", "group/+", "routing filter")
	group := fs.String("group", "g1", "consumer group")
	offset := fs.String("offset", "", "first|last|offset=N|timestamp=ms")
	manual := fs.Bool("manual", false, "x-auto-commit=false; ack after handling")
	nackSeqs := fs.String("nack", "", "comma list of seqs to always nack")
	rejectSeqs := fs.String("reject", "", "comma list of seqs to reject")
	noAck := fs.Bool("noack", false, "never ack in manual mode")
	work := fs.Duration("work", 0, "simulated handler time")
	dur := fs.Duration("dur", 30*time.Second, "run time (0 = until signal)")
	idle := fs.Duration("idle", 0, "exit after this long without a message (0 = off)")
	name := fs.String("name", "sub", "consumer name written into each record")
	_ = fs.Parse(args)

	nack := parseSet(*nackSeqs)
	reject := parseSet(*rejectSeqs)
	c := connect(*addr, "fqtest-"+*name)
	defer c.Close()

	var mu sync.Mutex
	var last atomic.Int64
	last.Store(time.Now().UnixNano())
	enc := json.NewEncoder(os.Stdout)
	opts := &fluxamqp.StreamConsumeOptions{QueueName: *queue, Filter: *filter, ConsumerGroup: *group, Offset: *offset}
	if *manual {
		f := false
		opts.AutoCommit = &f
	}
	must(c.SubscribeToStream(opts, func(m *fluxamqp.QueueMessage) {
		last.Store(time.Now().UnixNano())
		var p payload
		_ = json.Unmarshal(m.Body, &p)
		off, _ := m.StreamOffset()
		if *work > 0 {
			time.Sleep(*work)
		}
		action := "none"
		var err error
		switch {
		case reject[p.Seq]:
			action, err = "reject", m.Reject()
		case nack[p.Seq]:
			action, err = "nack", m.Nack()
		case *manual && !*noAck:
			action, err = "ack", m.Ack()
		}
		now := time.Now().UnixMilli()
		rec := map[string]any{
			"t": now, "sub": *name, "seq": p.Seq, "tag": p.Tag, "off": off, "at": p.At,
			"lat": now - p.At, "redeliv": m.Redelivered, "action": action, "rk": m.RoutingKey,
		}
		if dc, ok := m.Headers["x-delivery-count"]; ok {
			rec["dc"] = dc
		}
		if err != nil {
			rec["err"] = err.Error()
		}
		mu.Lock()
		_ = enc.Encode(rec)
		mu.Unlock()
	}))
	logf("subscribed %s group=%s filter=%s offset=%q manual=%v", *addr, *group, *filter, *offset, *manual)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	var deadline <-chan time.Time
	if *dur > 0 {
		deadline = time.After(*dur)
	}
	tick := time.NewTicker(500 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-sig:
			return
		case <-deadline:
			return
		case <-tick.C:
			if *idle > 0 && time.Since(time.Unix(0, last.Load())) > *idle {
				return
			}
		}
	}
}

func parseSet(s string) map[int]bool {
	out := map[int]bool{}
	for f := range strings.SplitSeq(s, ",") {
		if v, err := strconv.Atoi(strings.TrimSpace(f)); err == nil {
			out[v] = true
		}
	}
	return out
}

func logf(format string, a ...any) {
	fmt.Fprintf(os.Stderr, time.Now().Format("15:04:05.000")+" "+format+"\n", a...)
}

func must(err error) {
	if err != nil {
		logf("fatal: %v", err)
		os.Exit(1)
	}
}
