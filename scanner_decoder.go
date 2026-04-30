package httpclient

import (
	"bufio"
	"context"
	"io"
	"strings"
)

// init registers the default SSE decoder.
func init() {
	RegisterDecoder("text/event-stream", NewScannerDecoder)
	RegisterDecoder("text/event-stream; charset=utf-8", NewScannerDecoder)
}

const (
	scannerInitialBufferSize = 64 * 1024
	scannerMaxBufferSize     = 1024 * 1024
)

// NewScannerDecoder creates an SSE decoder based on bufio.Scanner.
func NewScannerDecoder(ctx context.Context, rc io.ReadCloser) Decoder {
	scanner := bufio.NewScanner(rc)
	scanner.Buffer(make([]byte, 0, scannerInitialBufferSize), scannerMaxBufferSize)

	return &ScannerDecoder{
		ctx:     ctx,
		rc:      rc,
		scanner: scanner,
	}
}

// ScannerDecoder implements Decoder using bufio.Scanner.
//
//nolint:containedctx // Checked.
type ScannerDecoder struct {
	ctx         context.Context
	rc          io.ReadCloser
	scanner     *bufio.Scanner
	current     *StreamEvent
	err         error
	lastEventID string
	eof         bool
	closed      bool
}

// Ensure ScannerDecoder implements Decoder.
var _ Decoder = (*ScannerDecoder)(nil)

// Next advances to the next event in the stream.
func (s *ScannerDecoder) Next() bool {
	if s.err != nil || s.eof {
		return false
	}

	select {
	case <-s.ctx.Done():
		s.err = s.ctx.Err()
		_ = s.Close()

		return false
	default:
	}

	eventType := ""
	dataLines := make([]string, 0, defaultEventLineCap)
	nextLastEventID := s.lastEventID
	lastEventIDUpdated := false

	for {
		scanned := s.scanner.Scan()
		if !scanned {
			if scanErr := s.scanner.Err(); scanErr != nil {
				s.err = scanErr
				_ = s.Close()

				return false
			}

			if lastEventIDUpdated {
				s.lastEventID = nextLastEventID
			}

			if len(dataLines) > 0 || eventType != "" {
				s.current = &StreamEvent{
					LastEventID: s.lastEventID,
					Type:        eventType,
					Data:        []byte(strings.Join(dataLines, "\n")),
				}
				s.eof = true
				_ = s.Close()

				return true
			}

			s.eof = true
			_ = s.Close()

			return false
		}

		select {
		case <-s.ctx.Done():
			s.err = s.ctx.Err()
			_ = s.Close()

			return false
		default:
		}

		line := s.scanner.Text()
		if line == "" {
			if lastEventIDUpdated {
				s.lastEventID = nextLastEventID
			}

			if len(dataLines) > 0 || eventType != "" {
				s.current = &StreamEvent{
					LastEventID: s.lastEventID,
					Type:        eventType,
					Data:        []byte(strings.Join(dataLines, "\n")),
				}

				return true
			}

			eventType = ""
			dataLines = dataLines[:0]
			nextLastEventID = s.lastEventID
			lastEventIDUpdated = false

			continue
		}

		field, value, ok := parseSSEField(line)
		if !ok {
			continue
		}

		switch field {
		case "data":
			dataLines = append(dataLines, value)
		case "event":
			eventType = value
		case "id":
			if !strings.ContainsRune(value, '\x00') {
				nextLastEventID = value
				lastEventIDUpdated = true
			}
		case "retry":
			// retry 字段由上游重连逻辑处理，这里仅做解析兼容。
		default:
		}
	}
}

// Current returns the current event data.
func (s *ScannerDecoder) Current() *StreamEvent {
	return s.current
}

// Err returns any error that occurred during streaming.
func (s *ScannerDecoder) Err() error {
	return s.err
}

// Close closes the stream and releases resources.
func (s *ScannerDecoder) Close() error {
	if s.closed {
		return nil
	}

	s.closed = true
	if s.rc != nil {
		return s.rc.Close()
	}

	return nil
}
