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

package dmap

import (
	"context"
	"testing"
	"time"

	"github.com/olric-data/olric/internal/testcluster"
	"github.com/olric-data/olric/internal/testutil"
	"github.com/stretchr/testify/require"
)

// Expire must keep the value of the key, on the owner and on its backups, and
// also when the key is owned by another member.
func TestDMap_Expire_KeepsValueInCluster(t *testing.T) {
	for _, replicaCount := range []int{1, 2} {
		t.Run("ReplicaCount="+string(rune('0'+replicaCount)), func(t *testing.T) {
			cluster := testcluster.New(NewService)
			c1 := testutil.NewConfig()
			c1.ReplicaCount = replicaCount
			s1 := cluster.AddMember(testcluster.NewEnvironment(c1)).(*Service)

			c2 := testutil.NewConfig()
			c2.ReplicaCount = replicaCount
			s2 := cluster.AddMember(testcluster.NewEnvironment(c2)).(*Service)
			defer cluster.Shutdown()

			ctx := context.Background()
			dm1, err := s1.NewDMap("mydmap")
			require.NoError(t, err)
			dm2, err := s2.NewDMap("mydmap")
			require.NoError(t, err)

			for i := 0; i < 20; i++ {
				key := testutil.ToKey(i)
				require.NoError(t, dm1.Put(ctx, key, testutil.ToVal(i), nil))
				require.NoError(t, dm1.Expire(ctx, key, time.Hour))
			}

			for _, dm := range []*DMap{dm1, dm2} {
				for i := 0; i < 20; i++ {
					e, err := dm.Get(ctx, testutil.ToKey(i))
					require.NoError(t, err)
					require.Equal(t, testutil.ToVal(i), e.Value())
					require.NotZero(t, e.TTL())
				}
			}
		})
	}
}
