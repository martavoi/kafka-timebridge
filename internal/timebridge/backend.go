package timebridge

import (
	"context"
	"errors"
	"time"
)

type Header struct {
	Key   string
	Value []byte
}

type Message struct {
	Key     []byte
	Value   []byte
	Headers []Header
	When    time.Time
	Where   string
}

type StoredMessage struct {
	Message
	Key string
}

// ErrRefused is a backend's error for a message it can never save.
var ErrRefused = errors.New("refused by the backend")

type BackendWriter interface {
	// Write saves a message. Any error but ErrRefused is worth a retry.
	Write(ctx context.Context, message Message) (*StoredMessage, error)
}

type BackendReader interface {
	// ReadBatch returns messages that are ready to be delivered (when <= now)
	// ordered by 'When' field in ascending order (oldest first), limited by the specified count.
	// It claims them: no other call returns them until the claim expires.
	ReadBatch(ctx context.Context, limit int) ([]StoredMessage, error)
}

type BackendDeleter interface {
	// Delete removes a message. One that isn't there is no error.
	Delete(ctx context.Context, key string) error
}

type BackendCloser interface {
	Close() error
}

type Backend interface {
	BackendWriter
	BackendReader
	BackendDeleter
	BackendCloser
}

// Backend type constants
const (
	BackendMemory    = "memory"
	BackendCouchbase = "couchbase"
	BackendMongoDB   = "mongodb"
)
