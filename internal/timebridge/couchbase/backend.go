package couchbase

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/couchbase/gocb/v2"
	"github.com/google/uuid"
	"github.com/martavoi/kafka-timebridge/internal/timebridge"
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

// ReadBatch reads the due messages and claims each with the CAS it was read
// with: if another instance changed the document since, that one has it.
func (s *Backend) ReadBatch(_ context.Context, limit int) ([]timebridge.StoredMessage, error) {
	bucket := s.cluster.Bucket(s.cfg.Bucket)
	scope := bucket.Scope(s.cfg.Scope)
	collection := scope.Collection(s.cfg.Collection)
	keyspace := fmt.Sprintf("`%s`.`%s`.`%s`", bucket.Name(), scope.Name(), collection.Name())

	now := time.Now().Unix()
	claimedUntil := now + int64(s.cfg.ClaimTTLSeconds)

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

	var docs []timebridge.StoredMessage
	for rows.Next() {
		var row struct {
			ID  string   `json:"id"`
			CAS gocb.Cas `json:"cas"`
			MessageDocument
		}
		if err := rows.Row(&row); err != nil {
			return nil, err
		}

		_, err := collection.MutateIn(row.ID,
			[]gocb.MutateInSpec{gocb.ReplaceSpec("claimed_until", claimedUntil, nil)},
			&gocb.MutateInOptions{Cas: row.CAS, Timeout: time.Duration(s.cfg.UpsertTimeout) * time.Second})
		// MutateIn reports a CAS mismatch as ErrDocumentExists.
		if errors.Is(err, gocb.ErrCasMismatch) || errors.Is(err, gocb.ErrDocumentExists) || errors.Is(err, gocb.ErrDocumentNotFound) {
			continue // claimed, or already delivered, by another instance
		}
		if err != nil {
			return nil, err
		}

		headers := make([]timebridge.Header, len(row.Headers))
		for i, h := range row.Headers {
			headers[i] = timebridge.Header(h)
		}
		docs = append(docs, timebridge.StoredMessage{
			Message: timebridge.Message{
				Key:     row.Key,
				Value:   row.Value,
				Headers: headers,
				When:    time.Unix(row.When, 0).UTC(),
				Where:   row.Where,
			},
			Key: row.ID,
		})
	}

	return docs, rows.Err()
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
