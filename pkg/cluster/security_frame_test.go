package cluster

import (
	"bytes"
	"errors"
	"strings"
	"testing"

	"github.com/avivklas/jaydb/pkg/storage"
)

func TestWriteBinaryResp_TruncatesLongErrorWithoutDesync(t *testing.T) {
	var buf bytes.Buffer
	longErr := strings.Repeat("e", 70000) // > math.MaxUint16, would truncate via uint16 cast before fix
	if err := writeBinaryResp(&buf, InterQueryResp{Err: longErr}); err != nil {
		t.Fatalf("writeBinaryResp failed: %v", err)
	}
	resp, err := readBinaryResp(&buf)
	if err != nil {
		t.Fatalf("readBinaryResp failed: %v", err)
	}
	if len(resp.Err) != maxFrameFieldSize {
		t.Fatalf("resp.Err len = %d, want %d", len(resp.Err), maxFrameFieldSize)
	}
	if buf.Len() != 0 {
		t.Fatalf("stream desynchronized: %d trailing unread bytes left in buffer", buf.Len())
	}
}

func TestWriteBinaryResp_RejectsOversizedKey(t *testing.T) {
	var buf bytes.Buffer
	err := writeBinaryResp(&buf, InterQueryResp{
		Object: &storage.Object{
			Key:   strings.Repeat("k", maxFrameFieldSize+1),
			ETag:  `"abc"`,
			Value: []byte("v"),
		},
	})
	if !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge, got %v", err)
	}
}

func TestNewNode_RequiresClusterSecretByDefault(t *testing.T) {
	_, err := NewNode(NodeConfig{
		NodeName: "insecure-default",
		BindAddr: "127.0.0.1",
	})
	if !errors.Is(err, ErrMissingClusterSecret) {
		t.Fatalf("expected ErrMissingClusterSecret, got %v", err)
	}
}
