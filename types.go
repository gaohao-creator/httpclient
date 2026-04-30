package httpclient

import (
	"context"
	"io"
	"sync"
)

// Stream represents a generic stream interface.
// The caller should check the Err() method to ensure there's no error.
type Stream[T any] interface {
	// Next indicates if there's a next item.
	Next() bool
	// Current returns the current event.
	Current() T
	// Err returns any error that occurred.
	Err() error
	// Close closes the stream.
	Close() error
}

type StreamEvent struct {
	LastEventID string `json:"last_event_id,omitempty"`
	Type        string `json:"type"`
	Data        []byte `json:"data"`
}

// Decoder defines the interface for decoding streaming responses.
type Decoder = Stream[*StreamEvent]

// DecoderFactory is a function that creates a Decoder from a ReadCloser.
type DecoderFactory func(ctx context.Context, rc io.ReadCloser) Decoder

// decoderRegistry holds registered stream decoders.
type decoderRegistry struct {
	mu       sync.RWMutex
	decoders map[string]DecoderFactory
}

// globalRegistry is the global decoder registry.
var globalRegistry = &decoderRegistry{
	decoders: make(map[string]DecoderFactory),
}

// RegisterDecoder registers a stream decoder for a specific content type.
func RegisterDecoder(contentType string, factory DecoderFactory) {
	globalRegistry.mu.Lock()
	defer globalRegistry.mu.Unlock()

	globalRegistry.decoders[contentType] = factory
}

// GetDecoder returns a decoder factory for the given content type.
func GetDecoder(contentType string) DecoderFactory {
	globalRegistry.mu.RLock()
	defer globalRegistry.mu.RUnlock()

	factory, exists := globalRegistry.decoders[contentType]

	if !exists {
		return NewDefaultSSEDecoder
	}

	return factory
}
