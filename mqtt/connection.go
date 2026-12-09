// Copyright (c) Abstract Machines
// SPDX-License-Identifier: Apache-2.0

package mqtt

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/absmach/fluxmq/mqtt/packets"
	v3 "github.com/absmach/fluxmq/mqtt/packets/v3"
	v5 "github.com/absmach/fluxmq/mqtt/packets/v5"
)

const controlBurst = 32

// closeDrainTimeout bounds how long a closed asynchronous connection keeps its
// socket open to flush control packets queued before Close, such as a refusal
// CONNACK or a server-initiated DISCONNECT. A peer that does not read cannot
// hold the socket open longer than this.
const closeDrainTimeout = time.Second

var (
	_ Connection = (*connection)(nil)

	ErrUnsupportedProtocolVersion = errors.New("unsupported MQTT protocol version")
	ErrCannotEncodeNilPacket      = errors.New("cannot encode nil packet")
	ErrSendQueueFull              = errors.New("send queue full")
	ErrPacketReadStalled          = errors.New("packet read stalled")
	// ErrSlowConsumer wraps ErrSendQueueFull so callers that treat a full
	// queue as backpressure keep working; the connection is already closed.
	ErrSlowConsumer = fmt.Errorf("%w: slow consumer disconnected", ErrSendQueueFull)
)

const (
	// ProtocolAuto enables protocol detection from the first CONNECT packet.
	ProtocolAuto = 0
	// ProtocolV3 forces MQTT v3/v3.1.1 packet decoding.
	ProtocolV3 = 4
	// ProtocolV5 forces MQTT v5 packet decoding.
	ProtocolV5 = 5
)

// Connection represents a network connection that can read/write MQTT packets.
// It also manages connection state and keep-alive.
type Connection interface {
	net.Conn
	PacketReader
	PacketWriter
	SetKeepAlive(t time.Duration) error
	SetOnDisconnect(fn func(graceful bool))
	Touch()
}

// PacketWriter is an interface for writing packets.
//
// Every method takes ownership of pkt: the packet is released on all paths,
// including every error return, and the caller must not touch it (or the
// payload it points into) afterwards. Packets are pooled and may carry a
// reference to a pooled payload buffer, so a caller that also released would
// hand the same packet or buffer to two owners.
type PacketWriter interface {
	WritePacket(pkt packets.ControlPacket) error
	WriteControlPacket(pkt packets.ControlPacket, onSent func()) error
	WriteDataPacket(pkt packets.ControlPacket, onSent func()) error
	// TryWriteDataPacket is a non-blocking variant of WriteDataPacket.
	// It returns ErrSendQueueFull immediately if the send queue is full,
	// without disconnecting or blocking the caller.
	TryWriteDataPacket(pkt packets.ControlPacket, onSent func()) error
}

type PacketReader interface {
	ReadPacket() (packets.ControlPacket, error)
}

// sendItem is queued for asynchronous socket writes.
type sendItem struct {
	pkt    packets.ControlPacket
	onSent func()
}

// sendBufSize is the size of the bufio.Writer used by the sendLoop
// to coalesce multiple packets into fewer syscalls.
const sendBufSize = 32 * 1024

// sendBufPool lends send buffers to busy connections; an idle one holds none.
var sendBufPool = sync.Pool{New: func() any { return bufio.NewWriterSize(nil, sendBufSize) }}

func acquireSendBuf(dst io.Writer) *bufio.Writer {
	w := sendBufPool.Get().(*bufio.Writer)
	w.Reset(dst)
	return w
}

func releaseSendBuf(w *bufio.Writer) {
	w.Reset(nil) // drops unflushed bytes and the socket reference
	sendBufPool.Put(w)
}

// connection wraps a net.Conn and provides MQTT packet-level I/O with state management.
type connection struct {
	conn net.Conn
	// sock is where packet bytes are written. It is conn itself, or a wrapper
	// that stamps a write deadline on each socket write when a write timeout is
	// configured. Built once so the write path never allocates.
	sock    io.Writer
	reader  io.Reader
	pr      packetReader // reused by ReadPacket; only the read goroutine touches it
	version int          // 0 = unknown, 3/4 = v3.1/v3.1.1, 5 = v5

	mu sync.RWMutex

	sendMu           sync.Mutex
	control          *sendQueue // nil in sync mode
	data             *sendQueue
	senderRunning    atomic.Bool // a send loop goroutine exists; see startSender
	closeCh          chan struct{}
	closeOnce        sync.Once
	socketClosed     chan struct{}
	socketCloseOnce  sync.Once
	closeTimer       atomic.Pointer[time.Timer] // force-closes the socket if the close drain stalls
	writeTimeout     time.Duration              // 0 = no write deadline
	maxPacketSize    int                        // 0 = unlimited
	disconnectOnFull bool
	closed           atomic.Bool

	slowTimeout  time.Duration // 0 = never disconnect a reader that cannot keep up
	fullSince    atomic.Int64  // UnixNano when the current full streak started; 0 = none
	streakBase   atomic.Uint64 // dequeued count when the streak started
	dequeued     atomic.Uint64 // data packets taken by the send loop
	slowConsumer atomic.Bool   // closed because the send queue stayed full past slowTimeout

	tracer atomic.Pointer[PacketTracer] // set while an operator traces this client

	lastActivity atomic.Int64 // UnixNano timestamp; updated lock-free by Touch()

	onDisconnect func(graceful bool)
}

// ConnOption configures optional connection behaviour.
type ConnOption func(*connection)

// WithMaxPacketSize rejects inbound packets whose remaining length exceeds
// maxSize bytes, before any memory is reserved for the body. A value <= 0
// leaves packets unbounded (the protocol ceiling of ~256 MiB).
func WithMaxPacketSize(maxSize int) ConnOption {
	return func(c *connection) {
		if maxSize > 0 {
			c.maxPacketSize = maxSize
		}
	}
}

// WithWriteTimeout bounds how long a single socket write may take. Without it a
// peer that stops reading can park a broker goroutine on a blocked write for as
// long as it likes. A value <= 0 leaves writes without a deadline.
func WithWriteTimeout(d time.Duration) ConnOption {
	return func(c *connection) {
		if d > 0 {
			c.writeTimeout = d
		}
	}
}

// WithSlowConsumerTimeout closes the connection when its data send queue has
// stayed full for longer than d while the peer drained less than one queue's
// worth, so a subscriber that has all but stopped reading is cut off instead
// of holding a full queue indefinitely. A value <= 0 disables it. Only
// asynchronous (queued) connections use it.
func WithSlowConsumerTimeout(d time.Duration) ConnOption {
	return func(c *connection) {
		if d > 0 {
			c.slowTimeout = d
		}
	}
}

// SlowConsumer reports whether the connection was closed by the slow consumer
// timeout.
func (c *connection) SlowConsumer() bool {
	return c.slowConsumer.Load()
}

// SlowConsumer reports whether conn was closed by the slow consumer timeout.
func SlowConsumer(conn any) bool {
	sc, ok := conn.(interface{ SlowConsumer() bool })
	return ok && sc.SlowConsumer()
}

// noteAccepted ends the full streak once the queue has drained to half. A
// reader that frees one slot at a time stays in it.
func (c *connection) noteAccepted() {
	if c.slowTimeout > 0 && c.fullSince.Load() != 0 && c.data.len() <= c.data.max/2 {
		c.fullSince.Store(0)
	}
}

// noteDequeued counts a data packet taken by the send loop.
func (c *connection) noteDequeued() {
	if c.slowTimeout > 0 {
		c.dequeued.Add(1)
	}
}

// noteFull records a refused write and closes the connection once the queue
// has stayed full past slowTimeout while the send loop drained less than one
// queue's worth: a reader that keeps up but is offered more than it can take
// is not slow, only dropped. It reports whether it closed it.
func (c *connection) noteFull() bool {
	if c.slowTimeout <= 0 {
		return false
	}
	now := time.Now().UnixNano()
	since := c.fullSince.Load()
	if since == 0 {
		if c.fullSince.CompareAndSwap(0, now) {
			c.streakBase.Store(c.dequeued.Load())
		}
		return false
	}
	if time.Duration(now-since) < c.slowTimeout {
		return false
	}
	if done := c.dequeued.Load(); done-c.streakBase.Load() >= uint64(c.data.max) {
		// Progressing: start a new window.
		c.streakBase.Store(done)
		c.fullSince.Store(now)
		return false
	}
	if !c.slowConsumer.CompareAndSwap(false, true) {
		return false
	}
	c.markClosed()
	c.closeSocket()
	return true
}

// deadlineWriter stamps the connection's write timeout on every socket write.
// The deadline is absolute and refreshed per write, so it never needs clearing.
type deadlineWriter struct {
	c *connection
}

func (w deadlineWriter) Write(p []byte) (int, error) {
	if err := w.c.conn.SetWriteDeadline(time.Now().Add(w.c.writeTimeout)); err != nil {
		return 0, err
	}
	return w.c.conn.Write(p)
}

// packetReadTimeout bounds reading the rest of a packet once its first byte
// has arrived.
const packetReadTimeout = 30 * time.Second

// packetReader moves the read deadline out once a packet starts, so a short
// poll deadline set by the caller cannot cut the packet and desync the stream.
// A timeout inside a packet is ErrPacketReadStalled, not a poll timeout.
type packetReader struct {
	conn    net.Conn
	r       io.Reader
	started bool
}

func (p *packetReader) Read(b []byte) (int, error) {
	n, err := p.r.Read(b)
	if p.started {
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return n, ErrPacketReadStalled
		}
		return n, err
	}
	if n > 0 {
		p.started = true
		if dErr := p.conn.SetReadDeadline(time.Now().Add(packetReadTimeout)); dErr != nil && err == nil {
			err = dErr
		}
	}
	return n, err
}

// NewConnection creates a new MQTT connection wrapping a network connection.
// queueSize <= 0 keeps synchronous writes; queueSize > 0 enables asynchronous queued writes.
func NewConnection(conn net.Conn, queueSize int, disconnectOnFull bool, opts ...ConnOption) Connection {
	return NewConnectionWithVersion(conn, queueSize, disconnectOnFull, ProtocolAuto, opts...)
}

// NewConnectionWithVersion creates a new MQTT connection with an optional forced protocol version.
// version = ProtocolAuto enables detection; ProtocolV3 or ProtocolV5 force decoding mode.
func NewConnectionWithVersion(conn net.Conn, queueSize int, disconnectOnFull bool, version int, opts ...ConnOption) Connection {
	c := &connection{
		conn:             conn,
		reader:           conn,
		version:          version,
		disconnectOnFull: disconnectOnFull,
	}
	for _, opt := range opts {
		opt(c)
	}

	c.sock = conn
	if c.writeTimeout > 0 {
		c.sock = deadlineWriter{c: c}
	}

	if queueSize > 0 {
		controlCap := queueSize / 4
		if controlCap < 1 {
			controlCap = 1
		}
		c.control = newSendQueue(controlCap, c.startSender)
		c.data = newSendQueue(queueSize, c.startSender)
		c.closeCh = make(chan struct{})
		c.socketClosed = make(chan struct{})
	}

	return c
}

// ReadPacket reads the next MQTT packet from the connection.
func (c *connection) ReadPacket() (packets.ControlPacket, error) {
	if c.version == 0 {
		// Detect protocol version from the first packet (CONNECT)
		ver, restored, err := packets.DetectProtocolVersion(c.reader)
		if err != nil {
			return nil, err
		}
		c.version = ver
		c.reader = restored
	}

	// Dispatch based on version
	var pkt packets.ControlPacket
	var err error

	c.pr = packetReader{conn: c.conn, r: c.reader}
	switch c.version {
	case 5:
		pkt, _, _, err = v5.ReadPacketLimit(&c.pr, c.maxPacketSize)
	case 3, 4:
		// v4 is MQTT 3.1.1, v3 is MQTT 3.1
		pkt, err = v3.ReadPacketLimit(&c.pr, c.maxPacketSize)
	default:
		err = ErrUnsupportedProtocolVersion
	}

	if err != nil {
		return nil, err
	}

	c.reader = c.conn
	c.trace(true, pkt)

	return pkt, nil
}

func (c *connection) WritePacket(pkt packets.ControlPacket) error {
	return c.WriteControlPacket(pkt, nil)
}

func (c *connection) WriteControlPacket(pkt packets.ControlPacket, onSent func()) error {
	if pkt == nil {
		return ErrCannotEncodeNilPacket
	}

	if c.control == nil {
		return c.writeSync(pkt, onSent)
	}

	if c.closed.Load() {
		pkt.Release()
		return net.ErrClosed
	}

	return c.push(c.control, sendItem{pkt: pkt, onSent: onSent}, false)
}

// push queues item, waiting for room until the connection closes. A data
// item that is accepted may end a slow-consumer streak.
func (c *connection) push(q *sendQueue, item sendItem, data bool) error {
	for {
		if q.tryPush(item) {
			if data {
				c.noteAccepted()
			}
			return nil
		}
		select {
		case <-q.space:
		case <-c.closeCh:
			item.pkt.Release()
			return net.ErrClosed
		}
	}
}

func (c *connection) WriteDataPacket(pkt packets.ControlPacket, onSent func()) error {
	if pkt == nil {
		return ErrCannotEncodeNilPacket
	}

	if c.data == nil {
		return c.writeSync(pkt, onSent)
	}

	if c.closed.Load() {
		pkt.Release()
		return net.ErrClosed
	}

	item := sendItem{pkt: pkt, onSent: onSent}
	if c.disconnectOnFull {
		if c.data.tryPush(item) {
			c.noteAccepted()
			return nil
		}
		if c.closed.Load() {
			pkt.Release()
			return net.ErrClosed
		}
		c.markClosed()
		c.closeSocket()
		pkt.Release()
		return ErrSendQueueFull
	}
	return c.push(c.data, item, true)
}

func (c *connection) TryWriteDataPacket(pkt packets.ControlPacket, onSent func()) error {
	if pkt == nil {
		return ErrCannotEncodeNilPacket
	}

	if c.data == nil {
		return c.writeSync(pkt, onSent)
	}

	if c.closed.Load() {
		pkt.Release()
		return net.ErrClosed
	}

	if c.data.tryPush(sendItem{pkt: pkt, onSent: onSent}) {
		c.noteAccepted()
		return nil
	}
	pkt.Release()
	if c.closed.Load() {
		return net.ErrClosed
	}
	if c.disconnectOnFull {
		c.markClosed()
		c.closeSocket()
		return ErrSendQueueFull
	}
	if c.noteFull() {
		return ErrSlowConsumer
	}
	return ErrSendQueueFull
}

func (c *connection) writeSync(pkt packets.ControlPacket, onSent func()) error {
	if c.closed.Load() {
		pkt.Release()
		return net.ErrClosed
	}

	c.sendMu.Lock()
	if c.closed.Load() {
		c.sendMu.Unlock()
		pkt.Release()
		return net.ErrClosed
	}
	c.trace(false, pkt)
	err := pkt.Pack(c.sock)
	c.sendMu.Unlock()
	pkt.Release()
	if err != nil {
		return err
	}

	// onSent runs after the connection is released, as the send loop runs it
	// after a flush. It takes session locks, and a disconnect writes its
	// DISCONNECT while holding the session lock: running it under sendMu would
	// let the two wait for each other.
	if onSent != nil {
		onSent()
	}
	return nil
}

// startSender runs the send loop unless one is running. The loop exits when the
// queues are empty, so an idle connection keeps no writer goroutine.
func (c *connection) startSender() {
	if c.senderRunning.CompareAndSwap(false, true) {
		go c.sendLoop()
	}
}

// idleExit ends an idle send loop, or reports false when work arrived after the
// last pop and this loop must go on. A producer that pushed while the loop was
// still marked running did not start another one.
func (c *connection) idleExit() bool {
	c.senderRunning.Store(false)
	if c.control.len() == 0 && c.data.len() == 0 && !c.closed.Load() {
		return true
	}
	return !c.senderRunning.CompareAndSwap(false, true) // lost to a newly started loop
}

func (c *connection) sendLoop() {
	idle := false
	defer func() {
		if !idle {
			c.drainSendQueues()
			c.closeSocket()
		}
	}()
	// w is borrowed from sendBufPool while there is work and returned before
	// the loop blocks idle, so an idle connection holds no send buffer.
	var w *bufio.Writer
	defer func() {
		if w != nil {
			releaseSendBuf(w)
		}
	}()
	// Reusable slice for onSent callbacks; fired after flush.
	var pending []func()

	for {
		if w == nil {
			w = acquireSendBuf(c.sock)
		}
		didWork := false

		// Phase 1: Drain pending control packets (up to burst limit).
		controlCount := 0
		for controlCount < controlBurst {
			if c.closed.Load() {
				c.drainControlOnClose(w, &pending)
				return
			}
			item, ok := c.control.tryPop()
			if !ok {
				break
			}
			if !c.doPack(w, item, &pending) {
				return
			}
			didWork = true
			controlCount++
		}

		// Phase 2: Process one data packet to prevent starvation.
		if controlCount == controlBurst {
			if c.closed.Load() {
				c.drainControlOnClose(w, &pending)
				return
			}
			if item, ok := c.data.tryPop(); ok {
				c.noteDequeued()
				if !c.doPack(w, item, &pending) {
					return
				}
				didWork = true
			}
			if !c.flushAndNotify(w, &pending) {
				return
			}
			continue
		}

		// Phase 3: Re-check the control queue, then pack at most one data packet.
		// This prevents speculative packing of multiple data packets ahead of
		// control packets that arrive while the socket is blocked.
		packedData := false
		for {
			if item, ok := c.control.tryPop(); ok {
				if !c.doPack(w, item, &pending) {
					return
				}
				didWork = true
				continue
			}
			if packedData {
				break
			}
			item, ok := c.data.tryPop()
			if !ok {
				break
			}
			c.noteDequeued()
			if !c.doPack(w, item, &pending) {
				return
			}
			didWork = true
			packedData = true
		}
		if !c.flushAndNotify(w, &pending) {
			return
		}
		if didWork {
			// Start a fresh scheduling cycle so control packets are checked
			// first again before taking another blocking read.
			continue
		}

		// Phase 4: nothing queued. The last flush emptied w; exit until the
		// next push or Close starts a loop again.
		releaseSendBuf(w)
		w = nil
		if c.idleExit() {
			idle = true
			return
		}
	}
}

// drainControlOnClose flushes anything already packed into w and control
// packets queued before Close, stopping after a DISCONNECT.
// Close only marks the connection closed, so a refusal CONNACK or DISCONNECT
// enqueued just before it still reaches the peer. Queued data packets are not
// written: QoS>0 deliveries are retried on reconnect. A peer that does not read
// is cut off by the timer Close arms, which fails the blocked write.
func (c *connection) drainControlOnClose(w *bufio.Writer, pending *[]func()) {
	for {
		item, ok := c.control.tryPop()
		if !ok {
			c.flushAndNotify(w, pending)
			return
		}
		if !c.doPack(w, item, pending) {
			return
		}
	}
}

// closeSocket closes the asynchronous socket and signals its transport owner.
// The send loop, abort paths and the drain timer can all call it.
func (c *connection) closeSocket() {
	c.socketCloseOnce.Do(func() {
		if t := c.closeTimer.Load(); t != nil {
			t.Stop()
		}
		_ = c.conn.Close()
		close(c.socketClosed)
	})
}

// drainSendQueues releases packets left queued when the send loop exits, so a
// torn-down connection returns its pooled packets and payload buffers instead
// of stranding them in the queues. A producer that wins the race against
// markClosed can still enqueue after this runs; that packet is simply collected
// by the GC rather than pooled.
func (c *connection) drainSendQueues() {
	for _, q := range []*sendQueue{c.control, c.data} {
		for item, ok := q.tryPop(); ok; item, ok = q.tryPop() {
			item.pkt.Release()
		}
	}
}

// doPack serialises a packet into the buffered writer and reports whether the
// send loop should continue. A DISCONNECT flushes the final batch immediately.
// onSent callbacks fire after their batch is flushed to the socket.
func (c *connection) doPack(w *bufio.Writer, item sendItem, pending *[]func()) bool {
	terminal := item.pkt.Type() == packets.DisconnectType
	if terminal {
		// Start the bounded close before packing the final packet. Packing
		// itself can write to the socket when the buffer fills.
		_ = c.Close()
	}
	c.trace(false, item.pkt)
	if err := item.pkt.Pack(w); err != nil {
		item.pkt.Release()
		c.markClosed()
		c.closeSocket()
		return false
	}
	item.pkt.Release()
	if item.onSent != nil {
		*pending = append(*pending, item.onSent)
	}
	if terminal {
		c.flushAndNotify(w, pending)
		return false
	}
	return true
}

// flushAndNotify flushes the buffered writer to the socket, then fires all
// deferred onSent callbacks. If the flush fails the callbacks are discarded
// (the connection is closing; inflight messages will be retried on reconnect).
func (c *connection) flushAndNotify(w *bufio.Writer, pending *[]func()) bool {
	if w.Buffered() > 0 {
		if err := w.Flush(); err != nil {
			*pending = (*pending)[:0]
			c.markClosed()
			c.closeSocket()
			return false
		}
	}
	for _, fn := range *pending {
		fn()
	}
	*pending = (*pending)[:0]
	return true
}

func (c *connection) markClosed() {
	c.closed.Store(true)
	if c.closeCh != nil {
		c.closeOnce.Do(func() {
			close(c.closeCh)
		})
		// A loop drains queued control packets and closes the socket.
		if c.control != nil {
			c.startSender()
		}
	}
}

func (c *connection) Read(b []byte) (n int, err error) {
	return c.conn.Read(b)
}

func (c *connection) Write(b []byte) (n int, err error) {
	return c.conn.Write(b)
}

// Close closes the connection. New writes fail with net.ErrClosed as soon as it
// is called.
//
// Without a send queue the socket is closed immediately. With one, Close does
// not block: the send loop first flushes control packets queued before the
// call (a CONNACK refusing the connection, a DISCONNECT with a reason code)
// and then closes the socket, so "send, then close" delivers the reply. The
// drain is bounded by closeDrainTimeout, after which the socket is closed
// regardless.
func (c *connection) Close() error {
	if c.control == nil {
		c.markClosed()
		return c.conn.Close()
	}
	if c.closed.Load() {
		return nil
	}
	timer := time.AfterFunc(closeDrainTimeout, c.closeSocket)
	if !c.closeTimer.CompareAndSwap(nil, timer) {
		timer.Stop()
	}
	c.markClosed()
	return nil
}

// WaitForClose waits for an asynchronous socket to close after Close.
// Synchronous connections have already closed their socket when Close returns.
func (c *connection) WaitForClose() {
	if c.socketClosed != nil {
		<-c.socketClosed
	}
}

func (c *connection) LocalAddr() net.Addr {
	return c.conn.LocalAddr()
}

func (c *connection) RemoteAddr() net.Addr {
	return c.conn.RemoteAddr()
}

func (c *connection) SetReadDeadline(t time.Time) error {
	return c.conn.SetReadDeadline(t)
}

func (c *connection) SetWriteDeadline(t time.Time) error {
	return c.conn.SetWriteDeadline(t)
}

func (c *connection) SetDeadline(t time.Time) error {
	return c.conn.SetDeadline(t)
}

func (c *connection) SetKeepAlive(d time.Duration) error {
	// SetKeepAliveConfig is only available on *net.TCPConn
	// For TLS connections, we need to check the underlying connection type
	if tcpConn, ok := c.conn.(*net.TCPConn); ok {
		cfg := net.KeepAliveConfig{
			Enable:   true,
			Idle:     d,
			Interval: d,
		}
		return tcpConn.SetKeepAliveConfig(cfg)
	}
	// For other connection types (like TLS), keep-alive might be handled differently
	// or not supported - just return nil
	return nil
}

func (c *connection) SetOnDisconnect(fn func(graceful bool)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.onDisconnect = fn
}

func (c *connection) Touch() {
	c.lastActivity.Store(time.Now().UnixNano())
}
