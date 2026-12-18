// SPDX-License-Identifier: MPL-2.0

package raft

import (
	"testing"
	"time"
)

// pipelineContactTest is a leader's pipeline to one follower over the in-memory transport, with
// pipelineDecode consuming its responses as pipelineReplicate runs it. The follower's side is
// the test's: it decides whether each request gets an answer.
type pipelineContactTest struct {
	t        *testing.T
	follower *InmemTransport
	pipeline AppendPipeline
	s        *followerReplication
	stopCh   chan struct{}
	finishCh chan struct{}
}

func newPipelineContactTest(t *testing.T, timeout time.Duration) *pipelineContactTest {
	t.Helper()
	leaderAddr, leader := NewInmemTransportWithTimeout("", timeout)
	followerAddr, follower := NewInmemTransportWithTimeout("", timeout)
	leader.Connect(followerAddr, follower)
	follower.Connect(leaderAddr, leader)
	t.Cleanup(func() {
		_ = leader.Close()
		_ = follower.Close()
	})

	pipeline, err := leader.AppendEntriesPipeline("follower", followerAddr)
	if err != nil {
		t.Fatalf("opening the pipeline: %v", err)
	}
	pt := &pipelineContactTest{
		t:        t,
		follower: follower,
		pipeline: pipeline,
		s: &followerReplication{
			currentTerm: 1,
			peer:        Server{ID: "follower", Address: followerAddr},
			lastContact: time.Now().Add(-time.Hour),
			notify:      make(map[*verifyFuture]struct{}),
		},
		stopCh:   make(chan struct{}),
		finishCh: make(chan struct{}),
	}
	r := &Raft{logger: newTestLogger(t)}
	go r.pipelineDecode(pt.s, pipeline, pt.stopCh, pt.finishCh)
	t.Cleanup(func() {
		select {
		case <-pt.finishCh:
		default:
			close(pt.stopCh)
			<-pt.finishCh
		}
		_ = pipeline.Close()
	})
	return pt
}

// send pipelines one empty AppendEntries, as pipelineReplicate does when there's nothing new,
// and returns the RPC as the follower receives it.
func (pt *pipelineContactTest) send() RPC {
	pt.t.Helper()
	req := &AppendEntriesRequest{RPCHeader: RPCHeader{ProtocolVersion: ProtocolVersionMax}, Term: 1}
	if _, err := pt.pipeline.AppendEntries(req, new(AppendEntriesResponse)); err != nil {
		pt.t.Fatalf("pipelining AppendEntries: %v", err)
	}
	select {
	case rpc := <-pt.follower.Consumer():
		return rpc
	case <-time.After(5 * time.Second):
		pt.t.Fatal("the follower never received the request")
		return RPC{}
	}
}

// A pipelined AppendEntries that fails (here a timeout: the follower never answers) isn't
// contact. Counting it kept a leader that had lost its quorum leading for up to one transport
// timeout past LeaderLeaseTimeout, since checkLeaderLease reads these times.
func TestPipelineDecode_FailedRequestIsNotContact(t *testing.T) {
	pt := newPipelineContactTest(t, 50*time.Millisecond)
	before := pt.s.LastContact()

	pt.send() // Never answered.

	select {
	case <-pt.finishCh: // A failed request ends the pipeline; replication falls back to RPCs.
	case <-time.After(5 * time.Second):
		t.Fatal("pipelineDecode didn't return after the request failed")
	}
	if got := pt.s.LastContact(); !got.Equal(before) {
		t.Fatalf("a failed request counted as contact: last contact moved from %v to %v", before, got)
	}
}

// An answered one is contact, and the pipeline keeps going.
func TestPipelineDecode_AnsweredRequestIsContact(t *testing.T) {
	pt := newPipelineContactTest(t, 5*time.Second)
	before := pt.s.LastContact()

	rpc := pt.send()
	rpc.Respond(&AppendEntriesResponse{Term: 1, Success: true}, nil)

	deadline := time.Now().Add(5 * time.Second)
	for !pt.s.LastContact().After(before) {
		if time.Now().After(deadline) {
			t.Fatal("an answered request didn't count as contact")
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case <-pt.finishCh:
		t.Fatal("pipelineDecode returned after a successful response")
	default:
	}
}
