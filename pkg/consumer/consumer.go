// Package consumer implements a ZMQ event consumer that connects to
// SGLang engine instances and processes KV cache events.
package consumer

import (
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"math"
	"sync/atomic"
	"time"

	zmq "github.com/go-zeromq/zmq4"
	"github.com/vmihailenco/msgpack/v5"
)

const (
	initialBackoff = 1 * time.Second
	maxBackoff     = 30 * time.Second
)

// EventHandler is the interface for processing KV cache events.
type EventHandler interface {
	OnBlockStored(instanceID string, blockHashes []int64, parentBlockHash *int64, tokenIDs []int, blockSize int, loraID *int, medium string)
	OnBlockRemoved(instanceID string, blockHashes []int64, medium string)
	OnAllBlocksCleared(instanceID string)
}

// MetricsObserver receives consumer lifecycle notifications for metrics.
type MetricsObserver interface {
	OnMessageReceived(instanceID string)
	OnError(instanceID string)
	OnConnected(instanceID string)
	OnDisconnected(instanceID string)
	OnReconnect(instanceID string)
}

// Consumer connects to a SGLang instance's ZMQ PUB endpoint and
// consumes KV cache events with automatic reconnection.
type Consumer struct {
	instanceID string
	endpoint   string
	handler    EventHandler
	metrics    MetricsObserver
	logger     *slog.Logger
	connected  atomic.Bool
	msgCount   atomic.Int64
}

// NewConsumer creates a new consumer for the given SGLang instance.
func NewConsumer(instanceID, endpoint string, handler EventHandler, logger *slog.Logger) *Consumer {
	return &Consumer{
		instanceID: instanceID,
		endpoint:   endpoint,
		handler:    handler,
		logger:     logger.With("instance", instanceID),
	}
}

// SetMetrics sets the metrics observer for this consumer.
func (c *Consumer) SetMetrics(m MetricsObserver) {
	c.metrics = m
}

// IsConnected returns whether the consumer is currently connected.
func (c *Consumer) IsConnected() bool {
	return c.connected.Load()
}

// MessageCount returns the total messages processed.
func (c *Consumer) MessageCount() int64 {
	return c.msgCount.Load()
}

// Run starts consuming events with automatic reconnection.
// It blocks until the context is cancelled.
func (c *Consumer) Run(ctx context.Context) error {
	backoff := initialBackoff

	for {
		if ctx.Err() != nil {
			return nil
		}

		err := c.consumeLoop(ctx)
		if ctx.Err() != nil {
			c.logger.Info("consumer shutting down")
			return nil
		}

		// Connection failed or lost — record error and reconnect.
		c.setConnected(false)
		if c.metrics != nil {
			c.metrics.OnError(c.instanceID)
		}

		c.logger.Warn("consumer disconnected, will reconnect",
			"error", err,
			"backoff", backoff,
		)

		// Wait with backoff, respecting context cancellation.
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(backoff):
		}

		// Exponential backoff.
		backoff = time.Duration(math.Min(
			float64(backoff)*2,
			float64(maxBackoff),
		))

		if c.metrics != nil {
			c.metrics.OnReconnect(c.instanceID)
		}
		c.logger.Info("attempting reconnection", "endpoint", c.endpoint)
	}
}

func (c *Consumer) consumeLoop(ctx context.Context) error {
	sub := zmq.NewSub(ctx)
	defer sub.Close()

	if err := sub.SetOption(zmq.OptionSubscribe, ""); err != nil {
		return fmt.Errorf("set subscribe option: %w", err)
	}

	if err := sub.Dial(c.endpoint); err != nil {
		return fmt.Errorf("connect to %s: %w", c.endpoint, err)
	}

	c.logger.Info("connected to ZMQ endpoint", "endpoint", c.endpoint)
	c.setConnected(true)

	for {
		msg, err := sub.Recv()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("recv: %w", err)
		}

		c.msgCount.Add(1)
		if c.metrics != nil {
			c.metrics.OnMessageReceived(c.instanceID)
		}

		if err := c.processMessage(msg); err != nil {
			c.logger.Error("process message error", "error", err)
			if c.metrics != nil {
				c.metrics.OnError(c.instanceID)
			}
		}
	}
}

func (c *Consumer) setConnected(v bool) {
	c.connected.Store(v)
	if c.metrics == nil {
		return
	}
	if v {
		c.metrics.OnConnected(c.instanceID)
	} else {
		c.metrics.OnDisconnected(c.instanceID)
	}
}

// processMessage handles a ZMQ multipart message.
// Wire format: [topic_bytes, seq_bytes(8), msgpack_payload]
func (c *Consumer) processMessage(msg zmq.Msg) error {
	if len(msg.Frames) < 3 {
		return fmt.Errorf("expected at least 3 frames, got %d", len(msg.Frames))
	}

	// Frame 0: topic (ignored for now)
	// Frame 1: sequence number (8 bytes, little-endian uint64)
	if len(msg.Frames[1]) != 8 {
		return fmt.Errorf("expected 8-byte sequence, got %d bytes", len(msg.Frames[1]))
	}
	seq := binary.BigEndian.Uint64(msg.Frames[1])
	_ = seq // Available for ordering/dedup if needed.

	// Frame 2: msgpack payload (EventBatch)
	return c.decodeEventBatch(msg.Frames[2])
}

// decodeEventBatch decodes a msgpack-encoded EventBatch.
// EventBatch is encoded as an array: [ts, events, attn_dp_rank]
// Each event is a tagged struct: [type_tag_string, fields_array]
func (c *Consumer) decodeEventBatch(data []byte) error {
	var batch []interface{}
	if err := msgpack.Unmarshal(data, &batch); err != nil {
		return fmt.Errorf("unmarshal event batch: %w", err)
	}

	if len(batch) < 2 {
		return fmt.Errorf("event batch too short: %d elements", len(batch))
	}

	events, ok := batch[1].([]interface{})
	if !ok {
		return fmt.Errorf("events field is not an array: %T", batch[1])
	}

	for _, event := range events {
		if err := c.decodeEvent(event); err != nil {
			c.logger.Warn("skip event", "error", err)
		}
	}

	return nil
}

// decodeEvent decodes a single tagged event.
// msgspec with tag=True + array_like=True encodes as:
//
//	[type_tag, field1, field2, ...]  (flat array, tag is first element)
func (c *Consumer) decodeEvent(raw interface{}) error {
	arr, ok := raw.([]interface{})
	if !ok || len(arr) < 1 {
		return fmt.Errorf("event is not an array: %T", raw)
	}

	tag, ok := arr[0].(string)
	if !ok {
		return fmt.Errorf("event tag is not a string: %T", arr[0])
	}

	// Fields are everything after the tag.
	fields := arr[1:]

	switch tag {
	case "BlockStored":
		return c.handleBlockStored(fields)
	case "BlockRemoved":
		return c.handleBlockRemoved(fields)
	case "AllBlocksCleared":
		c.handler.OnAllBlocksCleared(c.instanceID)
		return nil
	default:
		c.logger.Debug("unknown event type", "tag", tag)
		return nil
	}
}

// handleBlockStored processes a BlockStored event.
// Fields: [block_hashes, parent_block_hash, token_ids, block_size, lora_id, medium]
func (c *Consumer) handleBlockStored(fields []interface{}) error {
	if len(fields) < 4 {
		return fmt.Errorf("BlockStored: expected at least 4 fields, got %d", len(fields))
	}

	blockHashes, err := toInt64Slice(fields[0])
	if err != nil {
		return fmt.Errorf("BlockStored.block_hashes: %w", err)
	}

	var parentBlockHash *int64
	if fields[1] != nil {
		v, err := toInt64(fields[1])
		if err != nil {
			return fmt.Errorf("BlockStored.parent_block_hash: %w", err)
		}
		parentBlockHash = &v
	}

	tokenIDs, err := toIntSlice(fields[2])
	if err != nil {
		return fmt.Errorf("BlockStored.token_ids: %w", err)
	}

	blockSize, err := toInt(fields[3])
	if err != nil {
		return fmt.Errorf("BlockStored.block_size: %w", err)
	}

	var loraID *int
	if len(fields) > 4 && fields[4] != nil {
		v, err := toInt(fields[4])
		if err != nil {
			return fmt.Errorf("BlockStored.lora_id: %w", err)
		}
		loraID = &v
	}

	var medium string
	if len(fields) > 5 {
		if s, ok := fields[5].(string); ok {
			medium = s
		}
	}

	c.handler.OnBlockStored(c.instanceID, blockHashes, parentBlockHash, tokenIDs, blockSize, loraID, medium)
	return nil
}

// handleBlockRemoved processes a BlockRemoved event.
// Fields: [block_hashes, medium]
func (c *Consumer) handleBlockRemoved(fields []interface{}) error {
	if len(fields) < 1 {
		return fmt.Errorf("BlockRemoved: expected at least 1 field, got %d", len(fields))
	}

	blockHashes, err := toInt64Slice(fields[0])
	if err != nil {
		return fmt.Errorf("BlockRemoved.block_hashes: %w", err)
	}

	var medium string
	if len(fields) > 1 {
		if s, ok := fields[1].(string); ok {
			medium = s
		}
	}

	c.handler.OnBlockRemoved(c.instanceID, blockHashes, medium)
	return nil
}

// Type conversion helpers for msgpack decoded values.

func toInt64Slice(v interface{}) ([]int64, error) {
	arr, ok := v.([]interface{})
	if !ok {
		return nil, fmt.Errorf("not an array: %T", v)
	}
	result := make([]int64, len(arr))
	for i, elem := range arr {
		val, err := toInt64(elem)
		if err != nil {
			return nil, fmt.Errorf("element %d: %w", i, err)
		}
		result[i] = val
	}
	return result, nil
}

func toInt64(v interface{}) (int64, error) {
	switch val := v.(type) {
	case int64:
		return val, nil
	case int8:
		return int64(val), nil
	case int16:
		return int64(val), nil
	case int32:
		return int64(val), nil
	case uint8:
		return int64(val), nil
	case uint16:
		return int64(val), nil
	case uint32:
		return int64(val), nil
	case uint64:
		return int64(val), nil
	case float64:
		return int64(val), nil
	default:
		return 0, fmt.Errorf("cannot convert %T to int64", v)
	}
}

func toIntSlice(v interface{}) ([]int, error) {
	arr, ok := v.([]interface{})
	if !ok {
		return nil, fmt.Errorf("not an array: %T", v)
	}
	result := make([]int, len(arr))
	for i, elem := range arr {
		val, err := toInt(elem)
		if err != nil {
			return nil, fmt.Errorf("element %d: %w", i, err)
		}
		result[i] = val
	}
	return result, nil
}

func toInt(v interface{}) (int, error) {
	val, err := toInt64(v)
	if err != nil {
		return 0, err
	}
	return int(val), nil
}
