package httpclient

import (
	"context"
	"io"
	"strings"
	"testing"
)

func TestScannerDecoder_Next_ParseEvents(t *testing.T) {
	ctx := context.Background()
	raw := strings.Join([]string{
		"id: 100",
		"event: message",
		"data: part-1",
		"data: part-2",
		"",
		"data: [DONE]",
		"",
	}, "\n")

	stream := NewScannerDecoder(ctx, io.NopCloser(strings.NewReader(raw)))

	if !stream.Next() {
		t.Fatalf("first Next() should return true, err=%v", stream.Err())
	}
	first := stream.Current()
	if first == nil {
		t.Fatal("first event should not be nil")
	}
	if first.LastEventID != "100" {
		t.Fatalf("unexpected first event id: %q", first.LastEventID)
	}
	if first.Type != "message" {
		t.Fatalf("unexpected first event type: %q", first.Type)
	}
	if got := string(first.Data); got != "part-1\npart-2" {
		t.Fatalf("unexpected first event data: %q", got)
	}

	if !stream.Next() {
		t.Fatalf("second Next() should return true, err=%v", stream.Err())
	}
	second := stream.Current()
	if second == nil {
		t.Fatal("second event should not be nil")
	}
	if second.LastEventID != "100" {
		t.Fatalf("unexpected second event id: %q", second.LastEventID)
	}
	if second.Type != "" {
		t.Fatalf("unexpected second event type: %q", second.Type)
	}
	if got := string(second.Data); got != "[DONE]" {
		t.Fatalf("unexpected second event data: %q", got)
	}

	if stream.Next() {
		t.Fatal("third Next() should return false")
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("unexpected stream err: %v", err)
	}
}

func TestScannerDecoder_Next_EmitLastEventOnEOF(t *testing.T) {
	ctx := context.Background()
	raw := "event: message\ndata: no-trailing-empty-line"

	stream := NewScannerDecoder(ctx, io.NopCloser(strings.NewReader(raw)))

	if !stream.Next() {
		t.Fatalf("Next() should return true on last event at EOF, err=%v", stream.Err())
	}
	ev := stream.Current()
	if ev == nil {
		t.Fatal("event should not be nil")
	}
	if got := string(ev.Data); got != "no-trailing-empty-line" {
		t.Fatalf("unexpected event data: %q", got)
	}

	if stream.Next() {
		t.Fatal("Next() should return false after EOF")
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("unexpected stream err: %v", err)
	}
}

func TestScannerDecoder_Next_SupportLargeLine(t *testing.T) {
	ctx := context.Background()
	large := strings.Repeat("a", 70*1024)
	raw := "data: " + large + "\n\n"

	stream := NewScannerDecoder(ctx, io.NopCloser(strings.NewReader(raw)))

	if !stream.Next() {
		t.Fatalf("Next() should return true for large line, err=%v", stream.Err())
	}
	ev := stream.Current()
	if ev == nil {
		t.Fatal("event should not be nil")
	}
	if got := string(ev.Data); got != large {
		t.Fatalf("unexpected event length: got=%d want=%d", len(got), len(large))
	}

	if stream.Next() {
		t.Fatal("Next() should return false at end")
	}
	if err := stream.Err(); err != nil {
		t.Fatalf("unexpected stream err: %v", err)
	}
}
