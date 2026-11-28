package plugin

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/grafana/grafana-plugin-sdk-go/backend"

	"github.com/grafana/mqtt-datasource/pkg/mqtt"
)

type replayClient struct {
	mqtt.Client
	topics *mqtt.TopicMap
}

func (c replayClient) GetTopic(k string) (*mqtt.Topic, bool) { return c.topics.Load(k) }

func TestSubscribeStream_ReplaysLastValue(t *testing.T) {
	topics := &mqtt.TopicMap{}
	topic := &mqtt.Topic{Path: "abc/uid/hash/default", Interval: time.Second}
	topics.Store(topic)
	ds := NewMQTTDatasource(replayClient{topics: topics}, "uid")
	ctx := backend.WithPluginContext(context.Background(), backend.PluginContext{Namespace: "default"})
	req := &backend.SubscribeStreamRequest{Path: "1s/abc/uid/hash/default"}

	resp, err := ds.SubscribeStream(ctx, req)
	if err != nil || resp.InitialData != nil {
		t.Fatalf("expected no initial data yet: %v", err)
	}
	topics.AddMessage(topic.Path, mqtt.Message{Timestamp: time.Now(), Value: []byte("42")})
	topic.Drain() // the running stream already consumed it
	resp, err = ds.SubscribeStream(ctx, req)
	if err != nil || resp.InitialData == nil {
		t.Fatalf("expected initial data: %v", err)
	}
	if !strings.Contains(string(resp.InitialData.Data()), "42") {
		t.Fatalf("unexpected data: %s", resp.InitialData.Data())
	}
}
