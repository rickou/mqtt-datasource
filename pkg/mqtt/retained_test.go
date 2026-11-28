package mqtt

import (
	"testing"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/grafana/grafana-plugin-sdk-go/backend/log"
)

type doneToken struct{ paho.Token }

func (doneToken) Wait() bool   { return true }
func (doneToken) Error() error { return nil }

type fakeMessage struct {
	paho.Message
	payload []byte
}

func (m fakeMessage) Payload() []byte { return m.payload }

// fakeBroker delivers a retained message before Subscribe returns.
type fakeBroker struct{ paho.Client }

func (f fakeBroker) Subscribe(_ string, _ byte, cb paho.MessageHandler) paho.Token {
	cb(f, fakeMessage{payload: []byte("42")})
	return doneToken{}
}

func TestSubscribe_KeepsEarlyRetainedMessage(t *testing.T) {
	c := &client{client: fakeBroker{}}
	// "dGVzdC9yZXRhaW5lZA" is "test/retained"
	key := "1s/dGVzdC9yZXRhaW5lZA/uid/hash/default"
	if _, err := c.Subscribe(key, log.DefaultLogger); err != nil {
		t.Fatal(err)
	}
	topic, ok := c.GetTopic(key)
	if !ok {
		t.Fatal("topic not stored")
	}
	if len(topic.Messages) != 1 {
		t.Fatalf("retained message lost: got %d messages", len(topic.Messages))
	}
}

func TestLastFrame_SurvivesDrain(t *testing.T) {
	c := &client{client: fakeBroker{}}
	key := "1s/dGVzdC9yZXRhaW5lZA/uid/hash/default"
	topic, err := c.Subscribe(key, log.DefaultLogger)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(topic.Drain()); n != 1 {
		t.Fatalf("drained %d messages", n)
	}
	frame, err := topic.LastFrame(log.DefaultLogger)
	if err != nil || frame == nil || frame.Rows() != 1 {
		t.Fatalf("no replay frame: %v %v", frame, err)
	}
}
