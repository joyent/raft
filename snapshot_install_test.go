// SPDX-License-Identifier: MPL-2.0

package raft

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"time"
)

// installTestFSM keeps nothing: these tests are about the follower's log, not its state.
type installTestFSM struct{}

func (installTestFSM) Apply(*Log) interface{} { return nil }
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
}

const installTestTerm = 2

func newInstallTestLeader(t *testing.T, monotonic bool) *installTestLeader {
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
	followerAddr, followerTrans := NewInmemTransport("")
	leaderAddr, leaderTrans := NewInmemTransport("")
	followerTrans.Connect(leaderAddr, leaderTrans)
	leaderTrans.Connect(followerAddr, followerTrans)

	follower, err := NewRaft(conf, installTestFSM{}, logs, store, NewInmemSnapshotStore(), followerTrans)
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
		config: EncodeConfiguration(Configuration{Servers: []Server{
			{ID: "leader", Address: leaderAddr},
			{ID: "follower", Address: followerAddr},
		}}),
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
		Term:               installTestTerm,
		LastLogIndex:       index,
		LastLogTerm:        installTestTerm,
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
		entries = append(entries, &Log{Index: i, Term: installTestTerm, Type: LogNoop})
	}
	var resp AppendEntriesResponse
	if err := l.trans.AppendEntries("follower", l.target, &AppendEntriesRequest{
		RPCHeader:         l.header(),
		Term:              installTestTerm,
		PrevLogEntry:      prev,
		PrevLogTerm:       installTestTerm,
		Entries:           entries,
		LeaderCommitIndex: last,
	}, &resp); err != nil {
		l.t.Fatal(err)
	}
	return resp.Success
}

func forEachLogStore(t *testing.T, test func(t *testing.T, l *installTestLeader)) {
	for _, monotonic := range []bool{false, true} {
		name := "compacting"
		if monotonic {
			name = "monotonic"
		}
		t.Run(name, func(t *testing.T) { test(t, newInstallTestLeader(t, monotonic)) })
	}
}

// A follower that has installed a snapshot and appended past it still accepts entries that follow
// the snapshot. A leader resends them after an AppendEntries to the follower times out: the
// follower was busy restoring, so the original was only queued, and it lands first. The previous
// entry is the snapshot's last one, which the log doesn't hold and isn't the last log entry, so
// without the fix the follower refused it and the leader walked back to a fresh install.
func TestInstallSnapshot_EntriesAfterTheSnapshotTwice(t *testing.T) {
	forEachLogStore(t, func(t *testing.T, l *installTestLeader) {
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
	forEachLogStore(t, func(t *testing.T, l *installTestLeader) {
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
	l := newInstallTestLeader(t, false)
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
