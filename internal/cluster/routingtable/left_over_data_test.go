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
	"errors"
	"testing"
	"time"

	"github.com/olric-data/olric/internal/cluster/partitions"
	"github.com/olric-data/olric/internal/testutil"
	"github.com/olric-data/olric/internal/testutil/mockfragment"
	"github.com/stretchr/testify/require"
)

func TestRoutingTable_LeftOverData(t *testing.T) {
	cluster := newTestCluster()
	defer cluster.cancel()

	c1 := testutil.NewConfig()
	rt1, err := cluster.addNode(c1)
	require.NoError(t, err)

	if !rt1.IsBootstrapped() {
		t.Fatalf("The coordinator node cannot be bootstrapped")
	}

	for partID := uint64(0); partID < c1.PartitionCount; partID++ {
		part := rt1.primary.PartitionByID(partID)
		ts := mockfragment.New()
		ts.Put("key", "value")
		part.Map().Store("test-data", ts)
	}

	c2 := testutil.NewConfig()
	rt2, err := cluster.addNode(c2)
	require.NoError(t, err)

	err = testutil.TryWithInterval(10, 100*time.Millisecond, func() error {
		if !rt2.IsBootstrapped() {
			return errors.New("the second node cannot be bootstrapped")
		}
		return nil
	})
	require.NoError(t, err)

	for partID := uint64(0); partID < c2.PartitionCount; partID++ {
		part := rt2.primary.PartitionByID(partID)
		ts := mockfragment.New()
		ts.Put("key", "value")
		part.Map().Store("test-data", ts)
	}

	rt1.UpdateEagerly()

	for partID := uint64(0); partID < c1.PartitionCount; partID++ {
		part := rt1.primary.PartitionByID(partID)
		if len(part.Owners()) != 2 {
			t.Fatalf("Expected partition owners count: 2. Got: %d, PartID: %d", part.OwnerCount(), partID)
		}
	}

}

func TestRoutingTable_BusyFragments(t *testing.T) {
	cluster := newTestCluster()
	defer func() { require.NoError(t, cluster.shutdown()) }()
	r, err := cluster.addNode(nil)
	require.NoError(t, err)

	r.Lock()
	defer r.Unlock()
	primary, backup := mockfragment.New(), mockfragment.New()
	r.primary.PartitionByID(0).Map().Store("busy", primary)
	r.backup.PartitionByID(1).Map().Store("busy", backup)
	unreachable := newUnreachableOwners()

	// Busy fragments must be reported even when empty. Other probes still work.
	primary.Lock()
	backup.Lock()
	_, primaryKnown := r.partitionKeyCount(0, r.This(), false, unreachable)
	_, backupKnown := r.partitionKeyCount(1, r.This(), true, unreachable)
	count, known := r.partitionKeyCount(2, r.This(), false, unreachable)
	reports, err := r.updateRoutingTableOnCluster()
	backup.Unlock()
	primary.Unlock()
	require.NoError(t, err)
	require.False(t, primaryKnown)
	require.False(t, backupKnown)
	require.True(t, known)
	require.Zero(t, count)
	require.Equal(t, &leftOverDataReport{Partitions: []uint64{0}, Backups: []uint64{1}}, reports[r.This()])

	reports, err = r.updateRoutingTableOnCluster()
	require.NoError(t, err)
	require.Equal(t, &leftOverDataReport{}, reports[r.This()])

	for id, f := range []*mockfragment.MockFragment{primary, backup} {
		f.Put("key", "value")
		count, known := r.partitionKeyCount(uint64(id), r.This(), f == backup, unreachable)
		require.True(t, known)
		require.Equal(t, int64(1), count)
	}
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
