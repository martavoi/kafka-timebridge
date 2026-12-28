package memory

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/martavoi/kafka-timebridge/internal/timebridge"
)

// Backend keeps messages in memory: a restart loses them.
type Backend struct {
	claimTTL time.Duration
	mu       sync.Mutex
	store    map[string]*entry
}

type entry struct {
	message      timebridge.Message
	claimedUntil time.Time
}

// NewBackend returns an empty backend, whose claims last claimTTL.
func NewBackend(claimTTL time.Duration) *Backend {
	return &Backend{claimTTL: claimTTL, store: map[string]*entry{}}
}

func (b *Backend) Write(_ context.Context, message timebridge.Message) (*timebridge.StoredMessage, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	key := uuid.New().String()
	b.store[key] = &entry{message: message}
	return &timebridge.StoredMessage{Message: message, Key: key}, nil
}

func (b *Backend) ReadBatch(_ context.Context, limit int) ([]timebridge.StoredMessage, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	var batch []timebridge.StoredMessage
	for key, e := range b.store {
		if !e.message.When.After(now) && !e.claimedUntil.After(now) {
			batch = append(batch, timebridge.StoredMessage{Message: e.message, Key: key})
		}
	}
	slices.SortFunc(batch, func(x, y timebridge.StoredMessage) int { return x.When.Compare(y.When) })
	batch = batch[:min(limit, len(batch))]

	// An undeliverable message waits for its next turn, and lets others pass.
	for _, m := range batch {
		b.store[m.Key].claimedUntil = now.Add(b.claimTTL)
	}
	return batch, nil
}

func (b *Backend) Delete(_ context.Context, key string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	delete(b.store, key)
	return nil
}

func (b *Backend) Close() error { return nil }
