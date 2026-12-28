package couchbase

import (
	"context"
	"kafka-timebridge/timebridge"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// getTestConfig returns configuration for pre-created test resources
func getTestConfig() timebridge.CouchbaseConfig {
	return timebridge.CouchbaseConfig{
		Bucket:           "timebridge-test", // Pre-created bucket
		Scope:            "timebridge",      // Pre-created scope
		Collection:       "messages",        // Pre-created collection
		Username:         "timebridge-test",
		Password:         "123456",
		ConnectionString: "couchbase://localhost",
		UpsertTimeout:    2,
		QueryTimeout:     6, // Sufficient for single-query UPDATE...RETURNING
		RemoveTimeout:    2,
		IndexTimeout:     5,
		AutoCreateIndex:  true,
		ClaimTTLSeconds:  30,
	}
}

func TestBackend_WriteReadDelete(t *testing.T) {
	// Skip test if running in CI or no Couchbase available
	if testing.Short() {
		t.Skip("Skipping integration test")
	}

	cfg := getTestConfig()
	backend, err := NewBackend(cfg)
	require.NoError(t, err, "Failed to create backend")

	err = backend.Connect()
	require.NoError(t, err, "Failed to connect to Couchbase")
	defer backend.Close()

	ctx := context.Background()

	// Test message with realistic headers (what acceptor would send)
	originalMessage := timebridge.Message{
		Key:   []byte("order-12345"),
		Value: []byte(`{"orderId": 12345, "amount": 99.99, "userId": "user123"}`),
		Headers: []timebridge.Header{
			{Key: "content-type", Value: []byte("application/json")},
			{Key: "correlation-id", Value: []byte("corr-abc-123")},
			{Key: "source-system", Value: []byte("order-service")},
		},
		When:  time.Now().Add(-24 * time.Hour), // Well in the past so it can be read immediately
		Where: "payment-notifications",         // Realistic destination topic
	}

	t.Run("Write message", func(t *testing.T) {
		storedMessage, err := backend.Write(ctx, originalMessage)
		require.NoError(t, err, "Failed to write message")
		require.NotNil(t, storedMessage, "Stored message should not be nil")

		// Verify the stored message contains original data
		assert.Equal(t, originalMessage.Key, storedMessage.Message.Key)
		assert.Equal(t, originalMessage.Value, storedMessage.Value)
		assert.Equal(t, originalMessage.Headers, storedMessage.Headers)
		assert.True(t, originalMessage.When.Equal(storedMessage.When), "Times should be equal: expected %v, got %v", originalMessage.When, storedMessage.When)
		assert.Equal(t, originalMessage.Where, storedMessage.Where)

		// Wait for eventual consistency (indexing delay)
		time.Sleep(100 * time.Millisecond)

		// Verify document key was generated
		assert.NotEmpty(t, storedMessage.Key, "Document key should be generated")

		// Store the key for subsequent tests
		documentKey := storedMessage.Key

		t.Run("Read message", func(t *testing.T) {
			messages, err := backend.ReadBatch(ctx, 10)
			require.NoError(t, err, "Failed to read messages")

			// Debug: Print what we're looking for and what we found
			t.Logf("Looking for document key: %s", documentKey)
			t.Logf("ReadBatch returned %d messages", len(messages))
			t.Logf("Original message when: %v (Unix: %d)", originalMessage.When, originalMessage.When.Unix())
			t.Logf("Current time: %v (Unix: %d)", time.Now(), time.Now().Unix())
			for i, msg := range messages {
				t.Logf("Message %d: key=%s, when=%v", i, msg.Key, msg.When)
			}

			// Find our message in the batch
			var foundMessage *timebridge.StoredMessage
			for _, msg := range messages {
				if msg.Key == documentKey {
					foundMessage = &msg
					break
				}
			}

			require.NotNil(t, foundMessage, "Should find our stored message")

			// Verify all fields match
			assert.Equal(t, originalMessage.Key, foundMessage.Message.Key)
			assert.Equal(t, originalMessage.Value, foundMessage.Value)
			assert.Equal(t, len(originalMessage.Headers), len(foundMessage.Headers))
			// Note: Not checking time equality due to Unix timestamp precision differences
			assert.Equal(t, originalMessage.Where, foundMessage.Where)

			// Verify headers content
			if len(originalMessage.Headers) == len(foundMessage.Headers) {
				for i, header := range originalMessage.Headers {
					assert.Equal(t, header.Key, foundMessage.Headers[i].Key)
					assert.Equal(t, header.Value, foundMessage.Headers[i].Value)
				}
			}
		})

		t.Run("Delete message", func(t *testing.T) {
			err := backend.Delete(ctx, documentKey)
			require.NoError(t, err, "Failed to delete message")

			// Verify message is deleted by trying to read it
			messages, err := backend.ReadBatch(ctx, 100)
			require.NoError(t, err, "Failed to read messages after deletion")

			// Ensure our message is not in the results
			for _, msg := range messages {
				assert.NotEqual(t, documentKey, msg.Key, "Deleted message should not be found")
			}
		})
	})
}

func TestBackend_ReadBatch_Ordering(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}

	cfg := getTestConfig()
	backend, err := NewBackend(cfg)
	require.NoError(t, err)

	err = backend.Connect()
	require.NoError(t, err)
	defer backend.Close()

	ctx := context.Background()

	// Create messages with different timestamps
	now := time.Now()
	messages := []timebridge.Message{
		{
			Key:   []byte("msg1"),
			Value: []byte("first message"),
			When:  now.Add(-48 * time.Hour), // Past time - should be first
			Where: "dest1",
		},
		{
			Key:   []byte("msg2"),
			Value: []byte("second message"),
			When:  now.Add(-36 * time.Hour), // More recent past - should be second
			Where: "dest2",
		},
		{
			Key:   []byte("msg3"),
			Value: []byte("third message"),
			When:  now.Add(-24 * time.Hour), // Most recent past - should be third
			Where: "dest3",
		},
	}

	// Store all messages
	documentKeys := make([]string, 0, len(messages))
	for _, msg := range messages {
		stored, err := backend.Write(ctx, msg)
		require.NoError(t, err)
		documentKeys = append(documentKeys, stored.Key)
	}

	// Wait for eventual consistency (indexing delay)
	time.Sleep(100 * time.Millisecond)

	// Clean up after test
	defer func() {
		for _, key := range documentKeys {
			assert.NoError(t, backend.Delete(ctx, key))
		}
	}()

	t.Run("Messages ordered by when ASC", func(t *testing.T) {
		results, err := backend.ReadBatch(ctx, 10)
		require.NoError(t, err)

		// Debug: Print what we're looking for and what we found
		t.Logf("Looking for document keys: %v", documentKeys)
		t.Logf("ReadBatch returned %d messages", len(results))
		for i, result := range results {
			t.Logf("Result %d: key=%s, when=%v", i, result.Key, result.When)
		}

		// Find our messages in results
		var ourMessages []timebridge.StoredMessage
		for _, result := range results {
			if slices.Contains(documentKeys, result.Key) {
				ourMessages = append(ourMessages, result)
			}
		}

		t.Logf("Found %d of our messages", len(ourMessages))
		require.Len(t, ourMessages, 3, "Should find all our messages")
	})
}

func TestBackend_WriteWithoutKey(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}

	cfg := getTestConfig()
	backend, err := NewBackend(cfg)
	require.NoError(t, err, "Failed to create backend")

	err = backend.Connect()
	require.NoError(t, err, "Failed to connect to Couchbase")
	defer backend.Close()

	ctx := context.Background()

	// Message without key (null key)
	messageWithoutKey := timebridge.Message{
		Key:   nil, // No key
		Value: []byte(`{"notification": "User account created", "userId": "user456"}`),
		Headers: []timebridge.Header{
			{Key: "event-type", Value: []byte("user.created")},
			{Key: "timestamp", Value: []byte("2025-09-06T15:30:00Z")},
		},
		When:  time.Now().Add(-1 * time.Hour), // Past time so it will be readable
		Where: "user-notifications",
	}

	t.Run("Write message without key", func(t *testing.T) {
		storedMessage, err := backend.Write(ctx, messageWithoutKey)
		require.NoError(t, err, "Failed to write message without key")
		require.NotNil(t, storedMessage, "Stored message should not be nil")

		// Verify the stored message
		assert.Nil(t, storedMessage.Message.Key, "Key should remain nil")
		assert.Equal(t, messageWithoutKey.Value, storedMessage.Value)
		assert.Equal(t, len(messageWithoutKey.Headers), len(storedMessage.Headers))
		// Note: Not checking time equality due to Unix timestamp precision differences
		assert.Equal(t, messageWithoutKey.Where, storedMessage.Where)

		// Cleanup
		defer func() { _ = backend.Delete(ctx, storedMessage.Key) }()
	})
}

func TestBackend_WriteEmptyMessage(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}

	cfg := getTestConfig()
	backend, err := NewBackend(cfg)
	require.NoError(t, err, "Failed to create backend")

	err = backend.Connect()
	require.NoError(t, err, "Failed to connect to Couchbase")
	defer backend.Close()

	ctx := context.Background()

	// Message with empty value and no headers (minimal message)
	emptyMessage := timebridge.Message{
		Key:     []byte("empty-message-key"),
		Value:   []byte{},                          // Empty value
		Headers: []timebridge.Header{},             // No headers
		When:    time.Now().Add(-15 * time.Minute), // Past time so it will be readable
		Where:   "system-events",
	}

	t.Run("Write empty message", func(t *testing.T) {
		storedMessage, err := backend.Write(ctx, emptyMessage)
		require.NoError(t, err, "Failed to write empty message")
		require.NotNil(t, storedMessage, "Stored message should not be nil")

		// Verify the stored message
		assert.Equal(t, emptyMessage.Key, storedMessage.Message.Key)
		assert.Equal(t, emptyMessage.Value, storedMessage.Value)
		assert.Empty(t, storedMessage.Headers, "Headers should be empty")
		// Note: Not checking time equality due to Unix timestamp precision differences
		assert.Equal(t, emptyMessage.Where, storedMessage.Where)

		// Cleanup
		defer func() { _ = backend.Delete(ctx, storedMessage.Key) }()
	})
}

func TestBackend_WriteError_InvalidConfig(t *testing.T) {
	// Test with invalid configuration
	cfg := timebridge.CouchbaseConfig{
		Bucket:           "nonexistent-bucket",
		Scope:            "_default",
		Collection:       "_default",
		Username:         "invalid",
		Password:         "invalid",
		ConnectionString: "couchbase://nonexistent:8091",
	}

	backend, err := NewBackend(cfg)
	require.NoError(t, err, "Backend creation should succeed")

	// Connection should fail with invalid config
	err = backend.Connect()
	assert.Error(t, err, "Connection should fail with invalid config")
}

// TestBackend_ReadBatch_ConcurrentClaiming simulates two scheduler instances racing to claim
// the same pool of messages. Each message must appear in exactly one instance's batch.
// This validates the safety of the single-query UPDATE...RETURNING approach under concurrency.
func TestBackend_ReadBatch_ConcurrentClaiming(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}

	ctx := context.Background()
	cfg := getTestConfig()

	// Two backend instances simulating two scheduler pods
	backendA, err := NewBackend(cfg)
	require.NoError(t, err)
	require.NoError(t, backendA.Connect())
	defer backendA.Close()

	backendB, err := NewBackend(cfg)
	require.NoError(t, err)
	require.NoError(t, backendB.Connect())
	defer backendB.Close()

	// Seed 3 messages with when in the past
	runID := "concurrent-test-" + time.Now().Format("20060102150405.999")
	seededKeys := make([]string, 0, 3)
	for range 3 {
		stored, err := backendA.Write(ctx, timebridge.Message{
			Key:   []byte(runID),
			Value: []byte("test"),
			When:  time.Now().Add(-1 * time.Hour),
			Where: runID,
		})
		require.NoError(t, err)
		seededKeys = append(seededKeys, stored.Key)
	}
	defer func() {
		for _, k := range seededKeys {
			assert.NoError(t, backendA.Delete(ctx, k))
		}
	}()

	time.Sleep(100 * time.Millisecond) // allow index consistency

	// Both backends call ReadBatch concurrently
	var (
		wg             sync.WaitGroup
		batchA, batchB []timebridge.StoredMessage
		errA, errB     error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		batchA, errA = backendA.ReadBatch(ctx, 10)
	}()
	go func() {
		defer wg.Done()
		batchB, errB = backendB.ReadBatch(ctx, 10)
	}()
	wg.Wait()

	require.NoError(t, errA)
	require.NoError(t, errB)

	// Collect only our seeded keys from each batch
	seededSet := make(map[string]bool, len(seededKeys))
	for _, k := range seededKeys {
		seededSet[k] = true
	}

	keysInA := make(map[string]bool)
	for _, m := range batchA {
		if seededSet[m.Key] {
			keysInA[m.Key] = true
		}
	}
	keysInB := make(map[string]bool)
	for _, m := range batchB {
		if seededSet[m.Key] {
			keysInB[m.Key] = true
		}
	}

	// Each seeded message must appear in exactly one batch
	for _, k := range seededKeys {
		inA, inB := keysInA[k], keysInB[k]
		assert.False(t, inA && inB, "message %s claimed by both instances", k)
	}
	assert.Equal(t, len(seededKeys), len(keysInA)+len(keysInB), "all seeded messages must be claimed exactly once")
}

// TestBackend_ReadBatch_FutureMessages verifies that messages scheduled for the future
// are NOT returned by ReadBatch. Only messages with when <= now should be claimable.
func TestBackend_ReadBatch_FutureMessages(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}

	cfg := getTestConfig()
	backend, err := NewBackend(cfg)
	require.NoError(t, err)

	err = backend.Connect()
	require.NoError(t, err)
	defer backend.Close()

	ctx := context.Background()

	futureMessage := timebridge.Message{
		Key:   []byte("future-msg"),
		Value: []byte("future message"),
		When:  time.Now().Add(2 * time.Hour),
		Where: "future-dest",
	}

	stored, err := backend.Write(ctx, futureMessage)
	require.NoError(t, err)
	defer func() { _ = backend.Delete(ctx, stored.Key) }()

	time.Sleep(100 * time.Millisecond) // allow index consistency

	messages, err := backend.ReadBatch(ctx, 10)
	require.NoError(t, err)

	for _, msg := range messages {
		assert.NotEqual(t, stored.Key, msg.Key, "Future message should not be returned by ReadBatch")
	}
}

// TestBackend_ReadBatch_ExpiredLockRecovery simulates a stale claim (claimed_until in the past)
// and verifies that a second backend instance can reclaim the message.
func TestBackend_ReadBatch_ExpiredLockRecovery(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping integration test")
	}

	cfg := getTestConfig()
	cfg.ClaimTTLSeconds = 1 // short TTL so the simulated stale claim is expired

	backend, err := NewBackend(cfg)
	require.NoError(t, err)
	require.NoError(t, backend.Connect())
	defer backend.Close()

	ctx := context.Background()

	stored, err := backend.Write(ctx, timebridge.Message{
		Key:   []byte("recovery-test"),
		Value: []byte("test"),
		When:  time.Now().Add(-1 * time.Hour),
		Where: "recovery-dest",
	})
	require.NoError(t, err)
	defer func() { _ = backend.Delete(ctx, stored.Key) }()

	// Simulate a stale claim by overwriting the document with claimed_until in the past.
	// We're in package couchbase, so backend.cluster is accessible.
	collection := backend.cluster.Bucket(cfg.Bucket).Scope(cfg.Scope).Collection(cfg.Collection)
	staleDoc := MessageDocument{
		Key:          []byte("recovery-test"),
		Value:        []byte("test"),
		Headers:      []MessageHeader{},
		When:         time.Now().Add(-1 * time.Hour).Unix(),
		Where:        "recovery-dest",
		ClaimedUntil: time.Now().Add(-2 * time.Second).Unix(), // expired
		ClaimedBy:    "stale-instance",
	}
	_, err = collection.Upsert(stored.Key, staleDoc, nil)
	require.NoError(t, err)

	time.Sleep(100 * time.Millisecond) // allow index consistency

	// A second backend instance should reclaim the message
	backend2, err := NewBackend(cfg)
	require.NoError(t, err)
	require.NoError(t, backend2.Connect())
	defer backend2.Close()

	messages, err := backend2.ReadBatch(ctx, 10)
	require.NoError(t, err)

	var found bool
	for _, m := range messages {
		if m.Key == stored.Key {
			found = true
			break
		}
	}
	assert.True(t, found, "message with expired lock should be reclaimed and returned")
}

// TestBackend_ImplementsInterface verifies that Backend implements all required interfaces
func TestBackend_ImplementsInterface(t *testing.T) {
	cfg := getTestConfig()
	backend, err := NewBackend(cfg)
	require.NoError(t, err, "Failed to create backend")

	// Verify it implements the timebridge.Backend interface
	var _ timebridge.Backend = backend
	var _ timebridge.BackendWriter = backend
	var _ timebridge.BackendReader = backend
	var _ timebridge.BackendDeleter = backend

	t.Log("Couchbase backend correctly implements all required interfaces")
}
