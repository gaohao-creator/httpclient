package httpclient

import (
	"context"
	"io"
	"net/http"

	"github.com/gaohao-creator/httpclient/internal/client"
	"github.com/gaohao-creator/httpclient/internal/model"
	"github.com/gaohao-creator/httpclient/internal/stream"
)

type HttpClient = client.HttpClient

type Request = model.Request
type AuthConfig = model.AuthConfig

type Response = model.Response
type Resp[T any] = model.Resp[T]

type Error = model.Error

type Stream[T any] = stream.Stream[T]
type StreamEvent = stream.StreamEvent

type StreamDecoder = stream.Decoder
type StreamDecoderFactory = stream.DecoderFactory

func NewHttpClient() *HttpClient {
	return client.NewHttpClient()
}

func NewHttpClientWithClient(httpClient *http.Client) *HttpClient {
	return client.NewHttpClientWithClient(httpClient)
}

func ReadHTTPRequest(rawReq *http.Request) (*Request, error) {
	return model.ReadHTTPRequest(rawReq)
}

func Success[T any](data T) Resp[T] {
	return model.Success(data)
}

func Fail[T any](msg string, data T) Resp[T] {
	return model.Fail(msg, data)
}

func RegisterDecoder(contentType string, factory StreamDecoderFactory) {
	stream.RegisterDecoder(contentType, factory)
}

func GetDecoder(contentType string) StreamDecoderFactory {
	return stream.GetDecoder(contentType)
}

func NewDefaultSSEDecoder(ctx context.Context, rc io.ReadCloser) StreamDecoder {
	return stream.NewDefaultSSEDecoder(ctx, rc)
}

func NewScannerDecoder(ctx context.Context, rc io.ReadCloser) StreamDecoder {
	return stream.NewScannerDecoder(ctx, rc)
}
