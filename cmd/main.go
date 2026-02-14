package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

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
			APIKey: "sk-1234567890abcdef1234567890abcdef",
		},
	}

	stream, err := client.DoStream(context.Background(), req)
	if err != nil {
		fmt.Printf("stream request failed: %v\n", err)
		return
	}
	defer func() { _ = stream.Close() }()
	line := make([]string, 0)

	for stream.Next() {
		ev := stream.Current()
		if ev == nil {
			continue
		}
		var m map[string]interface{}
		_ = json.Unmarshal(ev.Data, &m)
		line = append(line, string(m["choices"].([]interface{})[0].(map[string]interface{})["delta"].(map[string]interface{})["content"].(string)))
		// fmt.Printf("data=%s\n", string(ev.Data))
	}
	fmt.Printf("line=%s\n", strings.Join(line, ""))

	if err := stream.Err(); err != nil {
		fmt.Printf("stream consume failed: %v\n", err)
	}
}
