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
	"testing"
	"time"

	"github.com/olric-data/olric/internal/cluster/partitions"
	"github.com/olric-data/olric/internal/testutil"
	"github.com/olric-data/olric/internal/testutil/mockfragment"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

func TestRoutingTable_BusyPartitionProbe(t *testing.T) {
	cluster := newTestCluster()
	defer func() { require.NoError(t, cluster.shutdown()) }()
	r, err := cluster.addNode(nil)
	require.NoError(t, err)

	for _, kind := range []partitions.Kind{partitions.PRIMARY, partitions.BACKUP} {
		t.Run(kind.String(), func(t *testing.T) {
			replica := kind == partitions.BACKUP
			ps := r.primary
			if replica {
				ps = r.backup
			}
			f := mockfragment.New()
			f.Put("key", "value")
			ps.PartitionByID(0).Map().Store("dmap.busy", f)

			// All probes in a routing pass share the same set of unreachable owners.
			unreachable := newUnreachableOwners()
			f.Lock()
			_, known := r.partitionKeyCount(0, r.This(), replica, unreachable)
			f.Unlock()
			require.False(t, known)

			n, known := r.partitionKeyCount(1, r.This(), replica, unreachable)
			require.True(t, known, "one busy partition suppressed an unrelated probe")
			require.Zero(t, n)

			n, known = r.partitionKeyCount(0, r.This(), replica, unreachable)
			require.True(t, known)
			require.Equal(t, int64(1), n)
		})
	}
}

func TestRoutingTable_ReportBusyFragment(t *testing.T) {
	c := testutil.NewConfig()
	c.PartitionCount = 2
	r := &RoutingTable{
		config:  c,
		primary: partitions.New(c.PartitionCount, partitions.PRIMARY),
		backup:  partitions.New(c.PartitionCount, partitions.BACKUP),
	}
	primary, backup := mockfragment.New(), mockfragment.New()
	r.primary.PartitionByID(0).Map().Store("dmap.busy", primary)
	r.backup.PartitionByID(1).Map().Store("dmap.busy", backup)

	// Even empty fragments must be retained if they cannot be inspected.
	primary.Lock()
	backup.Lock()
	done := make(chan struct{})
	var data []byte
	var err error
	go func() {
		defer close(done)
		data, err = r.prepareLeftOverDataReport()
	}()
	select {
	case <-done:
		primary.Unlock()
		backup.Unlock()
	case <-time.After(time.Second):
		primary.Unlock()
		backup.Unlock()
		<-done
		t.Fatal("ownership report blocked on a busy fragment")
	}
	require.NoError(t, err)
	var report leftOverDataReport
	require.NoError(t, msgpack.Unmarshal(data, &report))
	require.Equal(t, []uint64{0}, report.Partitions)
	require.Equal(t, []uint64{1}, report.Backups)

	data, err = r.prepareLeftOverDataReport()
	require.NoError(t, err)
	var next leftOverDataReport
	require.NoError(t, msgpack.Unmarshal(data, &next))
	require.Empty(t, next.Partitions)
	require.Empty(t, next.Backups)
}

func TestRoutingTable_BootstrapWithBusyFragment(t *testing.T) {
	for _, kind := range []partitions.Kind{partitions.PRIMARY, partitions.BACKUP} {
		t.Run(kind.String(), func(t *testing.T) {
			cluster := newTestCluster()
			defer func() { require.NoError(t, cluster.shutdown()) }()
			addNode := func() *RoutingTable {
				t.Helper()
				c := testutil.NewConfig()
				if kind == partitions.BACKUP {
					c.ReplicaCount = 2
				}
				c.BootstrapTimeout = time.Second
				r, err := cluster.addNode(c)
				require.NoError(t, err)
				return r
			}
			first, leaving := addNode(), addNode()
			require.NoError(t, leaving.CheckBootstrap())

			ps := first.primary
			if kind == partitions.BACKUP {
				ps = first.backup
			}
			f := mockfragment.New()
			f.Put("key", "value")
			ps.PartitionByID(0).Map().Store("dmap.busy", f)
			f.Lock()
			defer f.Unlock()

			// The replacement must bootstrap before eviction or migration releases the lock.
			require.NoError(t, leaving.Shutdown(context.Background()))
			replacement := addNode()
			require.NoError(t, replacement.CheckBootstrap())
		})
	}
}
