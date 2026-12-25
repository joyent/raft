// SPDX-License-Identifier: MPL-2.0

package raft

import (
	"io"
	"testing"
	"time"
)

// When pipelineDecode returns early (the follower refused an entry, or a request failed),
// pipelineReplicate can be inside a send that waits for room in the pipeline. Nobody reads the
// responses any more, so unless the pipeline is closed the send never returns: replication to that
// follower stops for as long as this leader leads, while its heartbeats go on as if all were well,
// and Shutdown never finishes.
func TestPipelineReplicate_ReturnsWhenDecodeStops(t *testing.T) {
	transports := map[string]func(t *testing.T) (leader, follower Transport){
		"inmem": func(t *testing.T) (Transport, Transport) {
			la, l := NewInmemTransportWithTimeout("", 5*time.Second)
			fa, f := NewInmemTransportWithTimeout("", 5*time.Second)
			l.Connect(fa, f)
			f.Connect(la, l)
			return l, f
		},
		"tcp": func(t *testing.T) (Transport, Transport) {
			l, err := NewTCPTransport("127.0.0.1:0", nil, 3, 5*time.Second, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			f, err := NewTCPTransport("127.0.0.1:0", nil, 3, 5*time.Second, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			return l, f
		},
	}
	for name, open := range transports {
		t.Run(name, func(t *testing.T) {
			leader, follower := open(t)
			defer func() {
				_ = leader.(WithClose).Close()
				_ = follower.(WithClose).Close()
			}()
			store := NewInmemStore()
			r := &Raft{
				logger: newTestLogger(t), trans: leader, logs: store, stable: store,
				localAddr: leader.LocalAddr(), shutdownCh: make(chan struct{}),
			}
			r.conf.Store(*inmemConfig(t))

			// Which of two ready cases pipelineReplicate's select takes is random, so repeat.
			for i := 0; i < 30; i++ {
				s := &followerReplication{
					currentTerm: 1, nextIndex: 1, stopCh: make(chan uint64, 1), triggerCh: make(chan struct{}),
					peer:   Server{ID: "follower", Address: follower.LocalAddr()},
					notify: make(map[*verifyFuture]struct{}),
				}
				done := make(chan struct{})
				go func() {
					defer close(done)
					_ = r.pipelineReplicate(s)
				}()
				// A busy leader: always another entry to send.
				go func() {
					for {
						select {
						case s.triggerCh <- struct{}{}:
						case <-done:
							return
						}
					}
				}()
				// The follower lets requests queue up, then refuses them.
				time.Sleep(5 * time.Millisecond)
				go func() {
					for {
						select {
						case rpc := <-follower.Consumer():
							rpc.Respond(&AppendEntriesResponse{Term: 1}, nil)
						case <-done:
							return
						}
					}
				}()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Fatalf("round %d: pipelineReplicate is stuck after the follower refused an entry", i)
				}
			}
		})
	}
}
