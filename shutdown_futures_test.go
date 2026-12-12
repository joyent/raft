// SPDX-License-Identifier: MPL-2.0

package raft

import (
	"errors"
	"io"
	"testing"
	"time"
)

// blockingFSM holds the FSM goroutine in Apply on an entry whose data is "block", until release
// is closed.
type blockingFSM struct {
	entered chan struct{}
	release chan struct{}
}

func (f *blockingFSM) Apply(l *Log) interface{} {
	if string(l.Data) == "block" {
		close(f.entered)
		<-f.release
	}
	return nil
}

func (*blockingFSM) Snapshot() (FSMSnapshot, error) { return nil, errors.New("no snapshots") }

func (*blockingFSM) Restore(r io.ReadCloser) error {
	_, err := io.Copy(io.Discard, r)
	return errors.Join(err, r.Close())
}

// A command or barrier committed just before a shutdown is answered, with its result or
// ErrRaftShutdown, rather than left blocking forever: the FSM goroutine exits on shutdown without
// answering what it has queued. Which of the two it gets is a race between the FSM and the
// shutdown, so the test repeats; the unanswered case used to come up about half the time.
func TestFuturesAnsweredOnShutdown(t *testing.T) {
	for i := 0; i < 20; i++ {
		conf := inmemConfig(t)
		conf.LocalID = "n1"
		store := NewInmemStore()
		addr, trans := NewInmemTransport("")
		fsm := &blockingFSM{entered: make(chan struct{}), release: make(chan struct{})}
		r, err := NewRaft(conf, fsm, store, store, NewInmemSnapshotStore(), trans)
		if err != nil {
			t.Fatal(err)
		}
		boot := Configuration{Servers: []Server{{ID: conf.LocalID, Address: addr}}}
		if err := r.BootstrapCluster(boot).Error(); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(10 * time.Second)
		for r.State() != Leader {
			if time.Now().After(deadline) {
				t.Fatal("no leader")
			}
			time.Sleep(10 * time.Millisecond)
		}

		r.Apply([]byte("block"), 0)
		<-fsm.entered
		later := r.Apply([]byte("later"), 0)
		barrier := r.Barrier(0)
		time.Sleep(50 * time.Millisecond) // Long enough for both to commit on a single node.
		shut := r.Shutdown()
		close(fsm.release)
		if err := shut.Error(); err != nil {
			t.Fatal(err)
		}

		for name, f := range map[string]Future{"apply": later, "barrier": barrier} {
			done := make(chan error, 1)
			go func() { done <- f.Error() }()
			select {
			case err := <-done:
				if err != nil && !errors.Is(err, ErrRaftShutdown) {
					t.Fatalf("round %d: %s: %v", i, name, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("round %d: %s was never answered", i, name)
			}
		}
	}
}

// Shutdown is final: a step-down the main loop handles after Shutdown (a vote request from the
// node a leadership transfer just went to, say) used to set Follower over it, so a node that had
// shut down reported itself a follower for good.
func TestShutdownStateIsFinal(t *testing.T) {
	conf := inmemConfig(t)
	conf.LocalID = "n1"
	conf.skipStartup = true // No main loop: the test plays its part.
	store := NewInmemStore()
	_, trans := NewInmemTransport("")
	r, err := NewRaft(conf, &MockFSM{}, store, store, NewInmemSnapshotStore(), trans)
	if err != nil {
		t.Fatal(err)
	}
	r.setState(Leader)
	if err := r.Shutdown().Error(); err != nil {
		t.Fatal(err)
	}
	r.setState(Follower) // What the leader loop does on a step-down.
	if got := r.State(); got != Shutdown {
		t.Fatalf("state after shutdown = %v, want Shutdown", got)
	}
}
