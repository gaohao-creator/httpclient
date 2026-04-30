package httpclient

import (
	"bufio"
	"context"
	"errors"
	"io"
	"strings"
)

const (
	// defaultSSEDecoder uses a small preallocation for event data slices.
	defaultEventLineCap = 4
)

// NewDefaultSSEDecoder creates a new default SSE decoder.
func NewDefaultSSEDecoder(ctx context.Context, rc io.ReadCloser) Decoder {
	return &defaultSSEDecoder{
		ctx:    ctx,
		rc:     rc,
		reader: bufio.NewReader(rc),
	}
}

// Ensure defaultSSEDecoder implements Decoder.
var _ Decoder = (*defaultSSEDecoder)(nil)

// defaultSSEDecoder implements Stream for Server-Sent Events with a raw body reader.
type defaultSSEDecoder struct {
	ctx         context.Context
	rc          io.ReadCloser
	reader      *bufio.Reader
	current     *StreamEvent
	err         error
	lastEventID string
	eof         bool
	closed      bool
}

// Next advances to the next event in the stream.
func (s *defaultSSEDecoder) Next() bool {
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
		rawLine, readErr := s.reader.ReadString('\n')
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			s.err = readErr
			_ = s.Close()

			return false
		}

		line := strings.TrimRight(rawLine, "\r\n")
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
		} else {
			field, value, ok := parseSSEField(line)
			if ok {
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

		if errors.Is(readErr, io.EOF) {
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
	}
}

// Current returns the current event data.
func (s *defaultSSEDecoder) Current() *StreamEvent {
	return s.current
}

// Err returns any error that occurred during streaming.
func (s *defaultSSEDecoder) Err() error {
	return s.err
}

// Close closes the stream and releases resources.
func (s *defaultSSEDecoder) Close() error {
	if s.closed {
		return nil
	}

	s.closed = true
	if s.rc != nil {
		return s.rc.Close()
	}

	return nil
}

func parseSSEField(line string) (field, value string, ok bool) {
	if strings.HasPrefix(line, ":") {
		return "", "", false
	}

	idx := strings.IndexByte(line, ':')
	if idx < 0 {
		return line, "", true
	}

	field = line[:idx]
	value = line[idx+1:]
	if len(value) > 0 && value[0] == ' ' {
		value = value[1:]
	}

	return field, value, true
}
