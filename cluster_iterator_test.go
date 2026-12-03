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

package olric

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/olric-data/olric/internal/testutil"
	"github.com/stretchr/testify/require"
)

func TestClusterClient_ScanMatch(t *testing.T) {
	cluster := newTestOlricCluster(t)
	db := cluster.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	defer func() {
		require.NoError(t, c.Close(ctx))
	}()

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	evenKeys := make(map[string]bool)
	for i := range 100 {
		var key string
		if i%2 == 0 {
			key = fmt.Sprintf("even:%s", testutil.ToKey(i))
			evenKeys[key] = false
		} else {
			key = fmt.Sprintf("odd:%s", testutil.ToKey(i))
		}
		err = dm.Put(ctx, key, i)
		require.NoError(t, err)
	}
	i, err := dm.Scan(ctx, Match("^even:"))
	require.NoError(t, err)
	var count int
	defer i.Close()

	for i.Next() {
		count++
		require.Contains(t, evenKeys, i.Key())
	}
	require.Equal(t, 50, count)
}

// newScanTestDMap starts a two-member cluster and returns a DMap that holds
// 100 keys, together with the set of inserted keys.
func newScanTestDMap(t *testing.T) (DMap, map[string]bool) {
	cl := newTestOlricCluster(t)
	db := cl.addMember(t)
	cl.addMember(t)

	ctx := context.Background()
	c, err := NewClusterClient([]string{db.name})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, c.Close(ctx))
	})

	dm, err := c.NewDMap("mydmap")
	require.NoError(t, err)

	allKeys := make(map[string]bool)
	for i := range 100 {
		err = dm.Put(ctx, testutil.ToKey(i), i)
		require.NoError(t, err)
		allKeys[testutil.ToKey(i)] = false
	}
	return dm, allKeys
}

func TestClusterClient_Scan(t *testing.T) {
	dm, allKeys := newScanTestDMap(t)

	i, err := dm.Scan(context.Background())
	require.NoError(t, err)

	var count int
	defer i.Close()

	for i.Next() {
		count++
		require.Contains(t, allKeys, i.Key())
	}
	require.Equal(t, 100, count)
}

func TestClusterIterator_ScanWhileRefreshingRoutingTable(t *testing.T) {
	// See #292, this test fails when you run it with the race flag
	dm, allKeys := newScanTestDMap(t)

	i, err := dm.Scan(context.Background(), Count(5))
	require.NoError(t, err)
	defer i.Close()

	var count int
	for i.Next() {
		count++
		require.Contains(t, allKeys, i.Key())
		if count%25 == 0 {
			// The iterator refreshes the routing table every second.
			// Pause so that the refreshes overlap the scan.
			time.Sleep(1100 * time.Millisecond)
		}
	}
	require.Equal(t, 100, count)
}
