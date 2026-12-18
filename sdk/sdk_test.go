package sdk

import (
	"context"
	"errors"
	"testing"
)

func TestDecodeIdentityAndTombstone(t *testing.T) {
	v := []byte(`{"op":"u","before":{"id":1},"after":{"id":1,"v":2},"source":{"name":"mysql","db":"db","table":"t","file":"bin.000001","pos":123,"row":0}}`)
	a, skip, err := Decode([]byte(`{"id":1}`), v, "t", 0, 12)
	if err != nil || skip || a.ID == "" {
		t.Fatalf("%+v %v %v", a, skip, err)
	}
	b, _, err := Decode([]byte(`{"id":1}`), v, "t", 0, 99)
	if err != nil || a.ID != b.ID {
		t.Fatal("redelivery identity changed")
	}
	_, skip, err = Decode(nil, nil, "t", 0, 100)
	if err != nil || !skip {
		t.Fatal("tombstone not skipped")
	}
	_, _, err = Decode(nil, []byte("{}"), "t", 0, 0)
	if !IsPermanent(err) {
		t.Fatal("expected permanent error")
	}
}
func TestHandlerAndClassification(t *testing.T) {
	h := PassThrough{}
	out, err := h.Handle(context.Background(), Event{Key: "1", Op: "d", Before: []byte(`{"id":1}`)})
	if err != nil || len(out) != 1 || !out[0].Deleted {
		t.Fatalf("%v %v", out, err)
	}
	_, err = h.Handle(context.Background(), Event{})
	if !IsPermanent(err) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = h.Handle(ctx, Event{})
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
