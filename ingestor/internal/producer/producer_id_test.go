package producer

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fakeProducerIDInitializer struct {
	started chan struct{}
	finish  chan struct{}
	id      int64
	epoch   int16
	err     error
	closed  bool
}

func (f *fakeProducerIDInitializer) ProducerID(ctx context.Context) (int64, int16, error) {
	if f.started != nil {
		close(f.started)
	}
	if f.finish != nil {
		select {
		case <-f.finish:
		case <-ctx.Done():
			return 0, 0, ctx.Err()
		}
	}
	return f.id, f.epoch, f.err
}

func (f *fakeProducerIDInitializer) Close() { f.closed = true }

func TestInitializeProducerIDWaitsForColdInitializationWithoutProducing(t *testing.T) {
	client := &fakeProducerIDInitializer{
		started: make(chan struct{}),
		finish:  make(chan struct{}),
		id:      42,
		epoch:   0,
	}
	done := make(chan error, 1)
	go func() { done <- initializeProducerID(context.Background(), client) }()

	select {
	case <-client.started:
	case <-time.After(time.Second):
		t.Fatal("producer ID initialization was not started")
	}
	select {
	case err := <-done:
		t.Fatalf("readiness returned before cold producer initialization completed: %v", err)
	default:
	}
	close(client.finish)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("initialize producer ID: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("readiness did not complete after producer ID initialization")
	}
}

func TestInitializeProducerIDPropagatesBrokerFailure(t *testing.T) {
	want := errors.New("broker rejected InitProducerID")
	client := &fakeProducerIDInitializer{err: want}
	if err := initializeProducerID(context.Background(), client); !errors.Is(err, want) {
		t.Fatalf("initializeProducerID error = %v, want %v", err, want)
	}
	if !client.closed {
		t.Fatal("producer client was not closed after initialization failure")
	}
}

func TestInitializeProducerIDRejectsUnavailableIdentity(t *testing.T) {
	client := &fakeProducerIDInitializer{id: -1, epoch: -1}
	if err := initializeProducerID(context.Background(), client); err == nil {
		t.Fatal("expected unavailable idempotent producer identity to fail closed")
	}
	if !client.closed {
		t.Fatal("producer client was not closed after unavailable identity")
	}
}

func TestInitializeProducerIDHonorsContextCancellation(t *testing.T) {
	client := &fakeProducerIDInitializer{started: make(chan struct{}), finish: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- initializeProducerID(ctx, client) }()
	select {
	case <-client.started:
	case <-time.After(time.Second):
		t.Fatal("producer ID initialization was not started")
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("initializeProducerID error = %v, want context.Canceled", err)
		}
		if !client.closed {
			t.Fatal("producer client was not closed after cancellation")
		}
	case <-time.After(time.Second):
		t.Fatal("initialization did not stop after cancellation")
	}
}

func TestInitializeProducerIDHonorsRequestDeadline(t *testing.T) {
	client := &fakeProducerIDInitializer{started: make(chan struct{}), finish: make(chan struct{})}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- initializeProducerID(ctx, client) }()
	select {
	case <-client.started:
	case <-time.After(time.Second):
		t.Fatal("producer ID initialization was not started")
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("initializeProducerID error = %v, want context.DeadlineExceeded", err)
		}
		if !client.closed {
			t.Fatal("producer client was not closed after deadline")
		}
	case <-time.After(time.Second):
		t.Fatal("initialization did not stop at its request deadline")
	}
}
