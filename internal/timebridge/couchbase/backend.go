package couchbase

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/couchbase/gocb/v2"
	"github.com/google/uuid"
	"github.com/martavoi/kafka-timebridge/internal/timebridge"
	"golang.org/x/sync/errgroup"
)

type MessageHeader struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

type MessageDocument struct {
	Key          []byte          `json:"key"`
	Value        []byte          `json:"value"`
	Headers      []MessageHeader `json:"headers"`
	When         int64           `json:"when"` // Unix timestamp in seconds for reliable comparison
	Where        string          `json:"where"`
	ClaimedUntil int64           `json:"claimed_until"` // Unix timestamp; 0 = unclaimed
}

type Backend struct {
	cfg     timebridge.CouchbaseConfig
	cluster *gocb.Cluster
}

func NewBackend(cfg timebridge.CouchbaseConfig) (*Backend, error) {
	return &Backend{cfg: cfg}, nil
}

func (s *Backend) Connect() error {
	cluster, err := gocb.Connect(s.cfg.ConnectionString, gocb.ClusterOptions{
		Authenticator: gocb.PasswordAuthenticator{
			Username: s.cfg.Username,
			Password: s.cfg.Password.String(),
		},
	})
	if err != nil {
		return err
	}

	s.cluster = cluster

	// Create indexes for efficient queries (if enabled)
	if s.cfg.AutoCreateIndex {
		keyspace := fmt.Sprintf("`%s`.`%s`.`%s`", s.cfg.Bucket, s.cfg.Scope, s.cfg.Collection)

		// Hot-path: find unclaimed/re-claimable messages ready for delivery
		idx := fmt.Sprintf(
			"CREATE INDEX IF NOT EXISTS timebridge_when_claimed_idx ON %s(`when`, claimed_until)",
			keyspace)
		_, err = s.cluster.Query(idx, &gocb.QueryOptions{
			Timeout: time.Duration(s.cfg.IndexTimeout) * time.Second,
		})
		if err != nil {
			return err
		}
	}

	return nil
}

func (s *Backend) Close() error {
	return s.cluster.Close(&gocb.ClusterCloseOptions{})
}

func (s *Backend) Write(_ context.Context, m timebridge.Message) (*timebridge.StoredMessage, error) {
	bucket := s.cluster.Bucket(s.cfg.Bucket)
	scope := bucket.Scope(s.cfg.Scope)
	collection := scope.Collection(s.cfg.Collection)

	headers := make([]MessageHeader, len(m.Headers))
	for i, h := range m.Headers {
		headers[i] = MessageHeader(h)
	}
	doc := MessageDocument{
		Key:     m.Key,
		Value:   m.Value,
		Headers: headers,
		When:    m.When.Unix(), // Store as Unix timestamp for reliable comparison
		Where:   m.Where,
		// ClaimedUntil is zero: the document is unclaimed.
	}

	key := uuid.New().String()

	_, err := collection.Upsert(key, doc, &gocb.UpsertOptions{
		Timeout: time.Duration(s.cfg.UpsertTimeout) * time.Second,
	})
	if errors.Is(err, gocb.ErrValueTooLarge) {
		return nil, fmt.Errorf("%w: %w", timebridge.ErrRefused, err)
	}
	if err != nil {
		return nil, err
	}

	return &timebridge.StoredMessage{
		Message: m,
		Key:     key,
	}, nil
}

// parallelClaims is enough to hide the network latency of a claim, and little
// load for any server.
const parallelClaims = 16

// candidate is a due message as it was read, before it is claimed.
type candidate struct {
	ID  string   `json:"id"`
	CAS gocb.Cas `json:"cas"`
	MessageDocument
}

func (c candidate) message() timebridge.StoredMessage {
	headers := make([]timebridge.Header, len(c.Headers))
	for i, h := range c.Headers {
		headers[i] = timebridge.Header(h)
	}
	return timebridge.StoredMessage{
		Message: timebridge.Message{
			Key:     c.Key,
			Value:   c.Value,
			Headers: headers,
			When:    time.Unix(c.When, 0).UTC(),
			Where:   c.Where,
		},
		Key: c.ID,
	}
}

// ReadBatch reads the due messages and claims each with the CAS it was read
// with: if another instance changed the document since, that one has it.
func (s *Backend) ReadBatch(ctx context.Context, limit int) ([]timebridge.StoredMessage, error) {
	now := time.Now().Unix()
	claimedUntil := now + int64(s.cfg.ClaimTTLSeconds)

	candidates, err := s.candidates(now, limit)
	if err != nil {
		return nil, err
	}

	claimed := make([]bool, len(candidates))
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(parallelClaims)
	for i, c := range candidates {
		group.Go(func() error {
			if err := groupCtx.Err(); err != nil {
				return err // a claim failed, or the daemon stops: start no more
			}
			var err error
			claimed[i], err = s.claim(c, claimedUntil)
			return err
		})
	}
	err = group.Wait()

	var messages []timebridge.StoredMessage
	for i, c := range candidates {
		if claimed[i] {
			messages = append(messages, c.message())
		}
	}
	if len(messages) > 0 {
		// Dropped, they would wait for their claims to expire. What failed is
		// still due: the next batch tries it again.
		return messages, nil
	}
	return nil, err
}

// candidates reads the messages that are due and unclaimed, oldest first.
func (s *Backend) candidates(now int64, limit int) ([]candidate, error) {
	keyspace := fmt.Sprintf("`%s`.`%s`.`%s`", s.cfg.Bucket, s.cfg.Scope, s.cfg.Collection)

	rows, err := s.cluster.Query(
		fmt.Sprintf(
			"SELECT META().id AS id, META().cas AS cas, `key`, `value`, `headers`, `when`, `where` "+
				"FROM %s "+
				"WHERE `when` <= $now AND claimed_until <= $now "+
				"ORDER BY `when` "+
				"LIMIT $limit",
			keyspace),
		&gocb.QueryOptions{
			Timeout:         time.Duration(s.cfg.QueryTimeout) * time.Second,
			NamedParameters: map[string]any{"now": now, "limit": limit},
		})
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var candidates []candidate
	for rows.Next() {
		var c candidate
		if err := rows.Row(&c); err != nil {
			return nil, err
		}
		candidates = append(candidates, c)
	}
	return candidates, rows.Err()
}

// claim says whether this instance got the message.
func (s *Backend) claim(c candidate, claimedUntil int64) (bool, error) {
	collection := s.cluster.Bucket(s.cfg.Bucket).Scope(s.cfg.Scope).Collection(s.cfg.Collection)

	_, err := collection.MutateIn(c.ID,
		[]gocb.MutateInSpec{gocb.ReplaceSpec("claimed_until", claimedUntil, nil)},
		&gocb.MutateInOptions{Cas: c.CAS, Timeout: time.Duration(s.cfg.UpsertTimeout) * time.Second})
	// MutateIn reports a CAS mismatch as ErrDocumentExists.
	if errors.Is(err, gocb.ErrCasMismatch) || errors.Is(err, gocb.ErrDocumentExists) || errors.Is(err, gocb.ErrDocumentNotFound) {
		return false, nil // claimed, or already delivered, by another instance
	}
	return err == nil, err
}

func (s *Backend) Delete(_ context.Context, key string) error {
	bucket := s.cluster.Bucket(s.cfg.Bucket)
	scope := bucket.Scope(s.cfg.Scope)
	collection := scope.Collection(s.cfg.Collection)

	_, err := collection.Remove(key, &gocb.RemoveOptions{
		Timeout: time.Duration(s.cfg.RemoveTimeout) * time.Second,
	})
	if errors.Is(err, gocb.ErrDocumentNotFound) {
		return nil
	}
	return err
}
