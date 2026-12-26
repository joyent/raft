// SPDX-License-Identifier: MPL-2.0

package raft

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"time"
)

// installTestFSM keeps only the indexes it's given: these tests are about the follower's log, not its state.
type installTestFSM struct{ applied chan uint64 }

func (f installTestFSM) Apply(l *Log) interface{} {
	f.applied <- l.Index
	return nil
}
func (installTestFSM) Snapshot() (FSMSnapshot, error) {
	return nil, errors.New("the follower takes no snapshots of its own")
}
func (installTestFSM) Restore(r io.ReadCloser) error {
	_, err := io.Copy(io.Discard, r)
	return errors.Join(err, r.Close())
}

// monotonicInmemStore is an InmemStore that reports itself monotonic, so an install empties it.
type monotonicInmemStore struct{ *InmemStore }

func (monotonicInmemStore) IsMonotonic() bool { return true }

// installTestLeader drives one follower by hand over the in-memory transport, so the order its
// RPCs arrive in is the test's to choose.
type installTestLeader struct {
	t        *testing.T
	trans    *InmemTransport
	follower *Raft
	logs     LogStore
	target   ServerAddress
	config   []byte
	term     uint64
	fsm      installTestFSM
}

// newInstallTestLeader starts the follower with an empty log, and a snapshot at the given index unless it's 0.
func newInstallTestLeader(t *testing.T, monotonic bool, snapshot uint64) *installTestLeader {
	t.Helper()
	conf := inmemConfig(t)
	conf.LocalID = "follower"
	// Long enough that the follower never campaigns while the test drives it.
	conf.HeartbeatTimeout = time.Hour
	conf.ElectionTimeout = time.Hour
	conf.LeaderLeaseTimeout = time.Hour
	conf.SnapshotInterval = time.Hour
	conf.SnapshotThreshold = 1 << 30

	store := NewInmemStore()
	var logs LogStore = store
	if monotonic {
		logs = monotonicInmemStore{store}
	}
	fsm := installTestFSM{applied: make(chan uint64, 100)}
	followerAddr, followerTrans := NewInmemTransport("")
	leaderAddr, leaderTrans := NewInmemTransport("")
	followerTrans.Connect(leaderAddr, leaderTrans)
	leaderTrans.Connect(followerAddr, followerTrans)

	config := Configuration{Servers: []Server{
		{ID: "leader", Address: leaderAddr},
		{ID: "follower", Address: followerAddr},
	}}
	snaps := NewInmemSnapshotStore()
	if snapshot > 0 {
		sink, err := snaps.Create(SnapshotVersionMax, snapshot, 2, config, 1, followerTrans)
		if err != nil {
			t.Fatal(err)
		}
		if err := sink.Close(); err != nil {
			t.Fatal(err)
		}
	}
	follower, err := NewRaft(conf, fsm, logs, store, snaps, followerTrans)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = follower.Shutdown().Error() })

	return &installTestLeader{
		t:        t,
		trans:    leaderTrans,
		follower: follower,
		logs:     logs,
		target:   followerAddr,
		term:     2,
		fsm:      fsm,
		config:   EncodeConfiguration(config),
	}
}

func (l *installTestLeader) header() RPCHeader {
	return RPCHeader{ProtocolVersion: ProtocolVersionMax, ID: []byte("leader"), Addr: []byte(l.trans.LocalAddr())}
}

// installSnapshot sends a snapshot at index, as a leader whose log no longer reaches back far
// enough for the follower does.
func (l *installTestLeader) installSnapshot(index uint64) {
	l.t.Helper()
	data := []byte("snapshot")
	var resp InstallSnapshotResponse
	if err := l.trans.InstallSnapshot("follower", l.target, &InstallSnapshotRequest{
		RPCHeader:          l.header(),
		SnapshotVersion:    SnapshotVersionMax,
		Term:               l.term,
		LastLogIndex:       index,
		LastLogTerm:        l.term,
		Configuration:      l.config,
		ConfigurationIndex: 1,
		Size:               int64(len(data)),
	}, &resp, bytes.NewReader(data)); err != nil {
		l.t.Fatal(err)
	}
	if !resp.Success {
		l.t.Fatalf("install of snapshot %d failed", index)
	}
}

// appendEntries sends the entries after prev, up to last, and says whether the follower took them.
func (l *installTestLeader) appendEntries(prev, last uint64) bool {
	l.t.Helper()
	entries := make([]*Log, 0, last-prev)
	for i := prev + 1; i <= last; i++ {
		entries = append(entries, &Log{Index: i, Term: l.term, Type: LogCommand})
	}
	var resp AppendEntriesResponse
	if err := l.trans.AppendEntries("follower", l.target, &AppendEntriesRequest{
		RPCHeader:         l.header(),
		Term:              l.term,
		PrevLogEntry:      prev,
		PrevLogTerm:       l.term,
		Entries:           entries,
		LeaderCommitIndex: last,
	}, &resp); err != nil {
		l.t.Fatal(err)
	}
	return resp.Success
}

func forEachLogStore(t *testing.T, snapshot uint64, test func(t *testing.T, l *installTestLeader)) {
	for _, monotonic := range []bool{false, true} {
		name := "compacting"
		if monotonic {
			name = "monotonic"
		}
		t.Run(name, func(t *testing.T) { test(t, newInstallTestLeader(t, monotonic, snapshot)) })
	}
}

// A follower that has installed a snapshot and appended past it still accepts entries that follow
// the snapshot. A leader resends them after an AppendEntries to the follower times out: the
// follower was busy restoring, so the original was only queued, and it lands first. The previous
// entry is the snapshot's last one, which the log doesn't hold and isn't the last log entry, so
// without the fix the follower refused it and the leader walked back to a fresh install.
func TestInstallSnapshot_EntriesAfterTheSnapshotTwice(t *testing.T) {
	forEachLogStore(t, 0, func(t *testing.T, l *installTestLeader) {
		l.installSnapshot(10)
		if !l.appendEntries(10, 11) {
			t.Fatal("entries after the snapshot refused")
		}
		if !l.appendEntries(10, 11) {
			t.Fatal("the same entries again, after the snapshot, refused")
		}
		if !l.appendEntries(11, 12) {
			t.Fatal("the next entry refused")
		}
	})
}

// A follower whose log runs past a snapshot it's sent still catches up from that snapshot; a new
// leader's latest snapshot can be older than what a follower has already appended. The install
// removed the entry at the snapshot's index (and, on a monotonic store, every entry) but left the
// cached last log entry where it was, so every later AppendEntries failed and the leader sent the
// snapshot again, in a loop that only a restart of the follower ended.
func TestInstallSnapshot_OlderThanTheFollowersLog(t *testing.T) {
	forEachLogStore(t, 0, func(t *testing.T, l *installTestLeader) {
		l.installSnapshot(10)
		if !l.appendEntries(10, 15) {
			t.Fatal("entries after the first snapshot refused")
		}

		l.installSnapshot(8)
		if !l.appendEntries(8, 20) {
			t.Fatal("entries after the older snapshot refused")
		}
		last, err := l.logs.LastIndex()
		if err != nil {
			t.Fatal(err)
		}
		if last != 20 || l.follower.LastIndex() != 20 {
			t.Fatalf("last index: store %d, raft %d; want 20", last, l.follower.LastIndex())
		}
	})
}

// Entries a follower holds past the installed snapshot are kept when they continue from it: the
// entry at the snapshot's index is in the log, with the snapshot's term.
func TestInstallSnapshot_KeepsEntriesThatContinueFromIt(t *testing.T) {
	l := newInstallTestLeader(t, false, 0)
	if !l.appendEntries(0, 20) {
		t.Fatal("initial entries refused")
	}
	l.installSnapshot(15)
	if got := l.follower.LastIndex(); got != 20 {
		t.Fatalf("last index after the install: %d, want 20", got)
	}
	if !l.appendEntries(20, 21) {
		t.Fatal("the next entry refused")
	}
}

// A leader's entries overrule the follower's snapshot: they're at indexes it covers, and of a later term. The
// follower has to go on from the log, for its votes and for its FSM. Without the fix its last entry stayed the
// snapshot's, so it voted for candidates without the entries it had just accepted, and the FSM got none of
// them until the log had passed the snapshot.
func TestAppendEntries_OverruleTheSnapshot(t *testing.T) {
	forEachLogStore(t, 10, func(t *testing.T, l *installTestLeader) {
		l.term++
		if !l.appendEntries(0, 6) {
			t.Fatal("the new leader's entries refused")
		}
		if index, term := l.follower.getLastEntry(); index != 6 || term != l.term {
			t.Fatalf("last entry: %d of term %d; want 6 of term %d", index, term, l.term)
		}
		if got := l.follower.AppliedIndex(); got != 6 {
			t.Fatalf("applied index: %d, want 6", got)
		}
		for want := uint64(1); want <= 6; want++ {
			select {
			case got := <-l.fsm.applied:
				if got != want {
					t.Fatalf("the FSM was given entry %d, want %d", got, want)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("the FSM wasn't given entry %d", want)
			}
		}
		if !l.appendEntries(6, 12) {
			t.Fatal("the next entries refused")
		}
	})
}

// Entries the snapshot covers that are of its own history, which a leader without a snapshot sends to a
// follower whose log is empty, leave it in place.
func TestAppendEntries_CoveredByTheSnapshot(t *testing.T) {
	forEachLogStore(t, 10, func(t *testing.T, l *installTestLeader) {
		if !l.appendEntries(0, 6) || !l.appendEntries(6, 12) {
			t.Fatal("entries refused")
		}
		if index, _ := l.follower.getLastSnapshot(); index != 10 {
			t.Fatalf("last snapshot: %d, want 10", index)
		}
		if got := <-l.fsm.applied; got != 11 {
			t.Fatalf("the FSM was given entry %d first, want 11", got)
		}
	})
}
