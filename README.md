# httpclient

`httpclient` 是一个 Go 语言的 HTTP 客户端基础库，用于统一处理普通请求与
SSE 流式请求，并提供认证、错误封装和可扩展的流式解码能力。

## 项目简介

- 统一请求模型：`Request` / `Response`
- 支持认证：`bearer`、`api_key`
- 支持两类调用：普通请求 `Do`、流式请求 `DoStream`
- 支持 SSE 解码扩展：可注册自定义解码器
- 错误结构化：HTTP 错误会返回 `*httpclient.Error`

## Example（main 文件形式）

下面是一个完整的 `main.go` 示例，演示普通请求的调用方式：

```go
package main

import (
	"context"
	"fmt"
	"net/http"

	"github.com/gaohao-creator/httpclient"
)

func main() {
	client := httpclient.NewHttpClient()

	req := &httpclient.Request{
		Method: http.MethodPost,
		URL:    "https://apis.iflow.cn/v1/chat/completions",
		Headers: http.Header{
			"Content-Type": []string{"application/json"},
		},
		Body: []byte(`{"model":"qwen3-max","messages":[{"role":"user","content":"hello"}]}`),
		Auth: &httpclient.AuthConfig{
			Type:   "bearer",
			APIKey: "sk-your-api-key",
		},
	}

	resp, err := client.Do(context.Background(), req)
	if err != nil {
		fmt.Printf("request failed: %v\n", err)
		return
	}

	fmt.Printf("status: %d\n", resp.StatusCode)
	fmt.Printf("body: %s\n", string(resp.Body))
}
```

下面是一个 `DoStream` 的 `main.go` 示例，演示如何消费 SSE 流式响应：

```go
package main

import (
	"context"
	"fmt"
	"net/http"

	"github.com/gaohao-creator/httpclient"
)

func main() {
	client := httpclient.NewHttpClient()

	req := &httpclient.Request{
		Method: http.MethodPost,
		URL:    "https://apis.iflow.cn/v1/chat/completions",
		Headers: http.Header{
			"Content-Type": []string{"application/json"},
		},
		Body: []byte(`{"model":"qwen3-max","messages":[{"role":"user","content":"hello"}],"stream":true}`),
		Auth: &httpclient.AuthConfig{
			Type:   "bearer",
			APIKey: "sk-your-api-key",
		},
	}

	stream, err := client.DoStream(context.Background(), req)
	if err != nil {
		fmt.Printf("stream request failed: %v\n", err)
		return
	}
	defer func() { _ = stream.Close() }()

	for stream.Next() {
		ev := stream.Current()
		if ev == nil {
			continue
		}
		fmt.Printf("event=%s data=%s\n", ev.Type, string(ev.Data))
	}

	if err := stream.Err(); err != nil {
		fmt.Printf("stream consume failed: %v\n", err)
	}
}
```
