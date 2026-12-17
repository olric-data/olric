// Copyright 2018-2026 The Olric Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package routingtable

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/olric-data/olric/internal/testutil"
)

func TestRoutingTable_Callback(t *testing.T) {
	c := testutil.NewConfig()
	rt := newRoutingTableForTest(c, testutil.NewServer(c))
	var num int32
	increase := func() {
		atomic.AddInt32(&num, 1)
	}
	rt.AddCallback(increase)
	rt.wg.Add(1)
	go rt.runCallbacks()
	<-time.After(100 * time.Millisecond)
	modified := atomic.LoadInt32(&num)
	if modified != 1 {
		t.Fatalf("Expected number: 1. Got: %v", modified)
	}
}

func TestRoutingTable_runCallbacksInBackgroundDuringShutdown(t *testing.T) {
	cluster := newTestCluster()
	defer cluster.cancel()

	rt, err := cluster.addNode(testutil.NewConfig())
	if err != nil {
		t.Fatalf("Expected nil. Got: %v", err)
	}
	// A slow callback keeps Shutdown waiting on callbacks that are running.
	rt.AddCallback(func() { time.Sleep(time.Millisecond) })

	// Command handlers keep starting callbacks while the routing table shuts
	// down and after it has. Under the race detector, a wg.Add that isn't
	// ordered before Shutdown's wg.Wait is reported.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				case <-time.After(100 * time.Microsecond):
					rt.runCallbacksInBackground()
				}
			}
		}()
	}
	time.Sleep(10 * time.Millisecond)
	if err := rt.Shutdown(context.Background()); err != nil {
		t.Fatalf("Expected nil. Got: %v", err)
	}
	time.Sleep(10 * time.Millisecond)
	close(stop)
	wg.Wait()
}
