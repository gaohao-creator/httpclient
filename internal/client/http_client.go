package client

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"

	"github.com/gaohao-creator/httpclient/internal/model"
	"github.com/gaohao-creator/httpclient/internal/stream"
)

// HttpClient implements the HttpClient interface.
type HttpClient struct {
	client *http.Client
}

// NewHttpClient creates a new HTTP client.
func NewHttpClient() *HttpClient {
	return &HttpClient{
		client: &http.Client{},
	}
}

// NewHttpClientWithClient creates a new HTTP client with a custom http.Client.
func NewHttpClientWithClient(client *http.Client) *HttpClient {
	return &HttpClient{
		client: client,
	}
}

// Do executes the HTTP request.
func (hc *HttpClient) Do(ctx context.Context, request *model.Request) (*model.Response, error) {
	rawReq, err := hc.buildHTTPRequest(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("failed to build HTTP request: %w", err)
	}

	rawReq.Header.Set("Accept", "application/json")

	rawResp, err := hc.client.Do(rawReq)
	if err != nil {
		return nil, fmt.Errorf("HTTP request failed: %w", err)
	}

	defer func() {
		closeErr := rawResp.Body.Close()
		if closeErr != nil {
			// todo 打日志
		}
	}()

	body, err := io.ReadAll(rawResp.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read response body: %w", err)
	}

	if rawResp.StatusCode >= 400 {
		return nil, &model.Error{
			Method:     rawReq.Method,
			URL:        rawReq.URL.String(),
			StatusCode: rawResp.StatusCode,
			Status:     rawResp.Status,
			Body:       body,
		}
	}

	response := &model.Response{
		StatusCode:  rawResp.StatusCode,
		Headers:     rawResp.Header,
		Body:        body,
		RawResponse: rawResp,
		Stream:      rawResp.Body,
	}

	return response, nil
}

// DoStream executes a streaming HTTP request using Server-Sent Events.
func (hc *HttpClient) DoStream(
	ctx context.Context,
	request *model.Request,
) (stream.Stream[*stream.StreamEvent], error) {
	rawReq, err := hc.buildHTTPRequest(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("failed to build HTTP request: %w", err)
	}

	rawReq.Header.Set("Accept", "text/event-stream")
	rawReq.Header.Set("Cache-Control", "no-cache")
	rawReq.Header.Set("Connection", "keep-alive")

	rawResp, err := hc.client.Do(rawReq)
	if err != nil {
		return nil, fmt.Errorf("HTTP stream request failed: %w", err)
	}

	if rawResp.StatusCode >= 400 {
		defer func() {
			closeErr := rawResp.Body.Close()
			if closeErr != nil {
				// todo 日志
			}
		}()

		body, readErr := io.ReadAll(rawResp.Body)
		if readErr != nil {
			return nil, readErr
		}

		return nil, &model.Error{
			Method:     rawReq.Method,
			URL:        rawReq.URL.String(),
			StatusCode: rawResp.StatusCode,
			Status:     rawResp.Status,
			Body:       body,
		}
	}

	contentType := rawResp.Header.Get("Content-Type")
	if contentType == "" {
		contentType = "text/event-stream"
	}

	decoderFactory := stream.GetDecoder(contentType)

	return decoderFactory(ctx, rawResp.Body), nil
}

func (hc *HttpClient) buildHTTPRequest(
	ctx context.Context,
	request *model.Request,
) (*http.Request, error) {
	var body io.Reader
	if len(request.Body) > 0 {
		body = bytes.NewReader(request.Body)
	}

	httpReq, err := http.NewRequestWithContext(ctx, request.Method, request.URL, body)
	if err != nil {
		return nil, err
	}

	httpReq.Header = request.Headers
	if httpReq.Header == nil {
		httpReq.Header = make(http.Header)
	}

	httpReq.Header.Set("User-Agent", "aihub/1.0")

	if request.Auth != nil {
		authErr := hc.applyAuth(httpReq, request.Auth)
		if authErr != nil {
			return nil, fmt.Errorf("failed to apply authentication: %w", authErr)
		}
	}

	return httpReq, nil
}

func (hc *HttpClient) applyAuth(req *http.Request, auth *model.AuthConfig) error {
	switch auth.Type {
	case "bearer":
		if auth.APIKey == "" {
			return fmt.Errorf("bearer token is required")
		}

		req.Header.Set("Authorization", "Bearer "+auth.APIKey)
	case "api_key":
		if auth.HeaderKey == "" {
			return fmt.Errorf("header key is required")
		}

		req.Header.Set(auth.HeaderKey, auth.APIKey)
	default:
		return fmt.Errorf("unsupported auth type: %s", auth.Type)
	}

	return nil
}
