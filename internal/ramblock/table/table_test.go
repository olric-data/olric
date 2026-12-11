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

package table

import (
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/olric-data/olric/internal/ramblock/entry"
	"github.com/olric-data/olric/pkg/storage"
	"github.com/stretchr/testify/require"
)

var key = "foobar"

const hkey uint64 = 18071988

func setupTable() (*Table, storage.Entry) {
	tb := New(1024)
	e := entry.New()
	e.SetKey(key)
	e.SetValue([]byte("foobar-value"))
	return tb, e
}

func TestTable_Put(t *testing.T) {
	tb, e := setupTable()
	err := tb.Put(hkey, e)
	require.NoError(t, err)
}

func TestTable_Get(t *testing.T) {
	tb, e := setupTable()
	err := tb.Put(hkey, e)
	require.NoError(t, err)

	value, err := tb.Get(hkey)
	require.NoError(t, err)

	require.Equal(t, e.Key(), value.Key())
	require.Equal(t, e.Value(), value.Value())
	require.Equal(t, e.TTL(), value.TTL())
	require.Equal(t, int64(0), e.LastAccess())
	require.NotEqual(t, int64(0), value.LastAccess())
}

func TestTable_Delete(t *testing.T) {
	tb, e := setupTable()

	err := tb.Put(hkey, e)
	require.NoError(t, err)

	err = tb.Delete(hkey)
	require.NoError(t, err)

	_, err = tb.Get(hkey)
	require.ErrorIs(t, ErrHKeyNotFound, err)
}

func TestTable_Check(t *testing.T) {
	tb, e := setupTable()
	err := tb.Put(hkey, e)
	require.NoError(t, err)

	require.True(t, tb.Check(hkey))

	err = tb.Delete(hkey)
	require.NoError(t, err)

	require.False(t, tb.Check(hkey))
}

func TestTable_PutRaw(t *testing.T) {
	tb, e := setupTable()

	err := tb.PutRaw(hkey, e.Encode())
	require.NoError(t, err)

	value, err := tb.Get(hkey)
	require.NoError(t, err)
	require.Equal(t, e, value)
}

// TestTable_PutRaw_OverwriteSameSize covers the in-place fast path: an entry
// with the same encoded size must reuse its slot, so no garbage is produced,
// Inuse stays flat and offsetIndex keeps a single offset for the key.
func TestTable_PutRaw_OverwriteSameSize(t *testing.T) {
	tb := New(1024)

	e1 := entry.New()
	e1.SetKey("mykey")
	e1.SetValue([]byte("value-1"))
	raw1 := e1.Encode()

	e2 := entry.New()
	e2.SetKey("mykey")
	e2.SetValue([]byte("value-2"))
	e2.SetTTL(4242)
	raw2 := e2.Encode()
	require.Equal(t, len(raw1), len(raw2), "test entries must have the same encoded size")

	require.NoError(t, tb.PutRaw(hkey, raw1))
	before := tb.Stats()

	require.NoError(t, tb.PutRaw(hkey, raw2))
	after := tb.Stats()

	// In-place rewrite: no new offset, no garbage.
	require.Equal(t, before.Inuse, after.Inuse)
	require.Equal(t, uint64(0), after.Garbage)
	require.Equal(t, 1, after.Length)

	// The whole entry, not only the value, must be replaced.
	stored, err := tb.GetRaw(hkey)
	require.NoError(t, err)
	require.Equal(t, raw2, stored)

	got, err := tb.Get(hkey)
	require.NoError(t, err)
	require.Equal(t, "value-2", string(got.Value()))

	ttl, err := tb.GetTTL(hkey)
	require.NoError(t, err)
	require.Equal(t, int64(4242), ttl)

	// The previous offset must not survive in offsetIndex, otherwise Scan
	// returns the same key twice.
	require.Equal(t, 1, scanCount(t, tb))

	require.NoError(t, tb.Delete(hkey))
	require.Equal(t, 0, scanCount(t, tb))
	require.Equal(t, uint64(0), tb.Stats().Inuse)
}

// TestTable_PutRaw_OverwriteDifferentSize covers the slow path: the previous
// entry must be removed from offsetIndex and charged to Garbage before the new
// payload is appended.
func TestTable_PutRaw_OverwriteDifferentSize(t *testing.T) {
	tb := New(1024)

	e1 := entry.New()
	e1.SetKey("mykey")
	e1.SetValue([]byte("a-longer-value"))
	raw1 := e1.Encode()

	e2 := entry.New()
	e2.SetKey("mykey")
	e2.SetValue([]byte("v"))
	e2.SetTTL(4242)
	raw2 := e2.Encode()
	require.NotEqual(t, len(raw1), len(raw2), "test entries must have different encoded sizes")

	require.NoError(t, tb.PutRaw(hkey, raw1))
	require.NoError(t, tb.PutRaw(hkey, raw2))

	stats := tb.Stats()
	require.Equal(t, uint64(len(raw2)), stats.Inuse)
	require.Equal(t, uint64(len(raw1)), stats.Garbage)
	require.Equal(t, 1, stats.Length)

	stored, err := tb.GetRaw(hkey)
	require.NoError(t, err)
	require.Equal(t, raw2, stored)

	require.Equal(t, 1, scanCount(t, tb))

	require.NoError(t, tb.Delete(hkey))
	require.Equal(t, 0, scanCount(t, tb))

	stats = tb.Stats()
	require.Equal(t, uint64(0), stats.Inuse)
	require.Equal(t, uint64(len(raw1)+len(raw2)), stats.Garbage)
	require.Equal(t, 0, stats.Length)
}

func scanCount(t *testing.T, tb *Table) int {
	t.Helper()

	var count int
	_, err := tb.Scan(0, 100, func(e storage.Entry) bool {
		count++
		return true
	})
	require.NoError(t, err)
	return count
}

func TestTable_GetRaw(t *testing.T) {
	tb, e := setupTable()

	err := tb.Put(hkey, e)
	require.NoError(t, err)

	raw, err := tb.GetRaw(hkey)
	require.NoError(t, err)
	extracted := entry.New()
	extracted.Decode(raw)

	require.Equal(t, e.Key(), extracted.Key())
	require.Equal(t, e.Value(), extracted.Value())
	require.Equal(t, e.TTL(), extracted.TTL())
	require.Equal(t, int64(0), e.LastAccess())
	require.NotEqual(t, int64(0), extracted.LastAccess())
}

func TestTable_GetRawKey(t *testing.T) {
	tb, e := setupTable()

	err := tb.Put(hkey, e)
	require.NoError(t, err)

	rawKey, err := tb.GetRawKey(hkey)
	require.NoError(t, err)
	require.Equal(t, key, string(rawKey))
}

func TestTable_GetKey(t *testing.T) {
	tb, e := setupTable()

	err := tb.Put(hkey, e)
	require.NoError(t, err)

	k, err := tb.GetKey(hkey)
	require.NoError(t, err)
	require.Equal(t, key, k)
}

func TestTable_SetState(t *testing.T) {
	tb, _ := setupTable()
	tb.SetState(ReadOnlyState)
	require.Equal(t, ReadOnlyState, tb.State())
}

func TestTable_GetTTL(t *testing.T) {
	tb, e := setupTable()
	ttl := time.Now().UnixNano()
	e.SetTTL(ttl)

	err := tb.Put(hkey, e)
	require.NoError(t, err)

	value, err := tb.GetTTL(hkey)
	require.NoError(t, err)
	require.Equal(t, ttl, value)
}

func TestTable_GetLastAccess(t *testing.T) {
	tb, e := setupTable()

	err := tb.Put(hkey, e)
	require.NoError(t, err)

	value, err := tb.GetLastAccess(hkey)
	require.NoError(t, err)
	require.NotEqual(t, 0, value)
}

func TestTable_UpdateTTL(t *testing.T) {
	tb, e := setupTable()
	ttl := time.Now().UnixNano()
	e.SetTTL(ttl)

	err := tb.Put(hkey, e)
	require.NoError(t, err)

	e.SetTTL(ttl + 1000)
	err = tb.UpdateTTL(hkey, e)
	require.NoError(t, err)

	value, err := tb.GetTTL(hkey)
	require.NoError(t, err)
	require.Equal(t, ttl+1000, value)
}

func TestTable_UpdateTTL_Update_LastAccess(t *testing.T) {
	tb, e := setupTable()

	err := tb.Put(hkey, e)
	require.NoError(t, err)

	lastAccessOne, err := tb.GetLastAccess(hkey)
	require.NoError(t, err)

	<-time.After(time.Millisecond)

	ttl := time.Now().UnixNano() + 1000
	e.SetTTL(ttl)

	err = tb.UpdateTTL(hkey, e)
	require.NoError(t, err)

	lastAccessTwo, err := tb.GetLastAccess(hkey)
	require.NoError(t, err)

	require.Greater(t, lastAccessTwo, lastAccessOne)
}

func TestTable_State(t *testing.T) {
	tb, _ := setupTable()
	require.Equal(t, ReadWriteState, tb.State())
}

func TestTable_Range(t *testing.T) {
	data := make(map[uint64]storage.Entry)

	tb := New(1 << 20)
	for i := 0; i < 100; i++ {
		e := entry.New()
		ikey := fmt.Sprintf("key-%d", i)
		idata := []byte(fmt.Sprintf("value-%d", i))
		ihkey := xxhash.Sum64String(ikey)
		e.SetKey(ikey)
		e.SetValue(idata)
		data[ihkey] = e

		err := tb.Put(ihkey, e)
		require.NoError(t, err)
	}

	tb.Range(func(hk uint64, e storage.Entry) bool {
		item, ok := data[hk]
		require.True(t, ok)

		require.Equal(t, item.Key(), e.Key())
		require.Equal(t, item.Value(), e.Value())
		require.Equal(t, item.TTL(), e.TTL())
		require.Equal(t, int64(0), item.LastAccess())
		require.NotEqual(t, int64(0), e.LastAccess())

		return true
	})
}

func TestTable_Stats(t *testing.T) {
	tb := New(1 << 20)
	for i := 0; i < 100; i++ {
		e := entry.New()
		ikey := fmt.Sprintf("key-%d", i)
		idata := []byte(fmt.Sprintf("value-%d", i))
		ihkey := xxhash.Sum64String(ikey)
		e.SetKey(ikey)
		e.SetValue(idata)
		err := tb.Put(ihkey, e)
		require.NoError(t, err)
	}

	s := tb.Stats()
	require.Equal(t, uint64(1<<20), s.Allocated)
	require.Equal(t, 100, s.Length)
	require.Equal(t, uint64(4280), s.Inuse)
	require.Equal(t, uint64(0), s.Garbage)

	for i := 0; i < 100; i++ {
		ikey := fmt.Sprintf("key-%d", i)
		ihkey := xxhash.Sum64String(ikey)
		err := tb.Delete(ihkey)
		require.NoError(t, err)
	}

	s = tb.Stats()
	require.Equal(t, uint64(1<<20), s.Allocated)
	require.Equal(t, 0, s.Length)
	require.Equal(t, uint64(0), s.Inuse)
	require.Equal(t, uint64(4280), s.Garbage)
}

func TestTable_Reset(t *testing.T) {
	tb := New(1 << 20)
	for i := 0; i < 100; i++ {
		e := entry.New()
		ikey := fmt.Sprintf("key-%d", i)
		idata := []byte(fmt.Sprintf("value-%d", i))
		ihkey := xxhash.Sum64String(ikey)
		e.SetKey(ikey)
		e.SetValue(idata)
		err := tb.Put(ihkey, e)
		require.NoError(t, err)
	}

	tb.Reset()

	stats := tb.Stats()
	require.Equal(t, RecycledState, tb.State())
	require.Equal(t, uint64(0), stats.Garbage)
	require.Equal(t, uint64(0), stats.Inuse)
	require.Equal(t, tb.allocated, stats.Allocated)
	require.Equal(t, 0, stats.Length)

	// Verify Scan returns no entries after Reset
	var count int
	cursor, err := tb.Scan(0, 100, func(e storage.Entry) bool {
		count++
		return true
	})
	require.NoError(t, err)
	require.Equal(t, uint64(0), cursor)
	require.Equal(t, 0, count)
}

func TestTable_Reset_RecycleScenario(t *testing.T) {
	tb := New(1 << 20)

	// Phase 1: Put initial entries
	for i := 0; i < 50; i++ {
		e := entry.New()
		ikey := fmt.Sprintf("old-key-%d", i)
		idata := []byte(fmt.Sprintf("old-value-%d", i))
		ihkey := xxhash.Sum64String(ikey)
		e.SetKey(ikey)
		e.SetValue(idata)
		err := tb.Put(ihkey, e)
		require.NoError(t, err)
	}

	// Phase 2: Reset (simulates compaction recycling)
	tb.Reset()
	tb.SetState(ReadWriteState) // mirrors makeTable() behavior

	// Phase 3: Put new entries into the recycled table
	newKeys := make(map[string]string)
	for i := 0; i < 10; i++ {
		e := entry.New()
		ikey := fmt.Sprintf("new-key-%d", i)
		idata := fmt.Sprintf("new-value-%d", i)
		ihkey := xxhash.Sum64String(ikey)
		e.SetKey(ikey)
		e.SetValue([]byte(idata))
		err := tb.Put(ihkey, e)
		require.NoError(t, err)
		newKeys[ikey] = idata
	}

	// Phase 4: Scan and verify ONLY new entries are returned
	scannedKeys := make(map[string]string)
	var cursor uint64
	var err error
	for {
		cursor, err = tb.Scan(cursor, 10, func(e storage.Entry) bool {
			scannedKeys[e.Key()] = string(e.Value())
			return true
		})
		require.NoError(t, err)
		if cursor == 0 {
			break
		}
	}

	require.Equal(t, len(newKeys), len(scannedKeys))
	for k, v := range newKeys {
		sv, ok := scannedKeys[k]
		require.True(t, ok, "expected key %s not found in scan results", k)
		require.Equal(t, v, sv)
	}
}

func TestTable_Scan(t *testing.T) {

	tb := New(1 << 20)
	for i := 0; i < 100; i++ {
		e := entry.New()
		key := fmt.Sprintf("key-%d", i)
		data := []byte(fmt.Sprintf("value-%d", i))
		hkey := xxhash.Sum64String(key)
		e.SetKey(key)
		e.SetValue(data)

		err := tb.Put(hkey, e)
		require.NoError(t, err)
	}

	var err error
	var cursor uint64
	for {
		cursor, err = tb.Scan(cursor, 10, func(e storage.Entry) bool {
			return true
		})
		require.NoError(t, err)
		if cursor == 0 {
			break
		}
	}
}

func TestTable_ScanRegexMatch(t *testing.T) {
	tb := New(1 << 20)
	for i := 0; i < 100; i++ {
		if i%2 == 0 {
			key = "even:" + strconv.Itoa(i)
		} else {
			key = "odd:" + strconv.Itoa(i)
		}
		e := entry.New()
		data := []byte(fmt.Sprintf("value-%d", i))
		hkey := xxhash.Sum64String(key)
		e.SetKey(key)
		e.SetValue(data)

		err := tb.Put(hkey, e)
		require.NoError(t, err)
	}

	var err error
	var num int
	var count int
	var cursor uint64
	for {
		num++
		cursor, err = tb.ScanRegexMatch(cursor, "even:", 10, func(e storage.Entry) bool {
			count++
			return true
		})
		require.NoError(t, err)
		if cursor == 0 {
			break
		}
	}

	require.Equal(t, 6, num)
	require.Equal(t, 50, count)
}

func TestTable_Put_ErrKeyTooLarge(t *testing.T) {
	tb := New(1 << 20)
	e := entry.New()
	longKey := strings.Repeat("k", MaxKeyLength)
	e.SetKey(longKey)
	e.SetValue([]byte("value"))

	err := tb.Put(hkey, e)
	require.ErrorIs(t, err, storage.ErrKeyTooLarge)
}

func TestTable_Put_OverwriteExistingKey(t *testing.T) {
	tb := New(1024)
	e1 := entry.New()
	e1.SetKey("mykey")
	e1.SetValue([]byte("old-value"))

	err := tb.Put(hkey, e1)
	require.NoError(t, err)

	statsBefore := tb.Stats()

	e2 := entry.New()
	e2.SetKey("mykey")
	e2.SetValue([]byte("new-value"))

	err = tb.Put(hkey, e2)
	require.NoError(t, err)

	got, err := tb.Get(hkey)
	require.NoError(t, err)
	require.Equal(t, "new-value", string(got.Value()))
	require.Equal(t, "mykey", got.Key())

	statsAfter := tb.Stats()
	require.Equal(t, 1, statsAfter.Length)
	require.Greater(t, statsAfter.Garbage, statsBefore.Garbage)
}

func TestTable_PutRaw_ErrNotEnoughSpace(t *testing.T) {
	tb := New(16)
	data := make([]byte, 32)
	err := tb.PutRaw(hkey, data)
	require.ErrorIs(t, err, ErrNotEnoughSpace)
}

func TestTable_Put_ErrNotEnoughSpace(t *testing.T) {
	tb := New(16)
	e := entry.New()
	e.SetKey("mykey")
	e.SetValue([]byte("some-value-that-is-too-large"))

	err := tb.Put(hkey, e)
	require.ErrorIs(t, err, ErrNotEnoughSpace)
}

func TestTable_GetRaw_ErrHKeyNotFound(t *testing.T) {
	tb := New(1024)
	_, err := tb.GetRaw(hkey)
	require.ErrorIs(t, err, ErrHKeyNotFound)
}

func TestTable_Delete_ErrHKeyNotFound(t *testing.T) {
	tb := New(1024)
	err := tb.Delete(hkey)
	require.ErrorIs(t, err, ErrHKeyNotFound)
}

func TestTable_UpdateTTL_ErrHKeyNotFound(t *testing.T) {
	tb := New(1024)
	e := entry.New()
	e.SetTTL(time.Now().UnixNano())
	err := tb.UpdateTTL(hkey, e)
	require.ErrorIs(t, err, ErrHKeyNotFound)
}

func TestTable_RangeHKey(t *testing.T) {
	tb := New(1 << 20)
	expected := make(map[uint64]struct{})
	for i := 0; i < 50; i++ {
		e := entry.New()
		ikey := fmt.Sprintf("key-%d", i)
		ihkey := xxhash.Sum64String(ikey)
		e.SetKey(ikey)
		e.SetValue([]byte(fmt.Sprintf("value-%d", i)))
		err := tb.Put(ihkey, e)
		require.NoError(t, err)
		expected[ihkey] = struct{}{}
	}

	collected := make(map[uint64]struct{})
	tb.RangeHKey(func(hk uint64) bool {
		collected[hk] = struct{}{}
		return true
	})
	require.Equal(t, expected, collected)

	// Test early stop: callback returns false after first call
	var count int
	tb.RangeHKey(func(hk uint64) bool {
		count++
		return false
	})
	require.Equal(t, 1, count)
}

func TestTable_ScanRegexMatch_InvalidRegex(t *testing.T) {
	tb := New(1024)
	e := entry.New()
	e.SetKey("test")
	e.SetValue([]byte("value"))
	err := tb.Put(hkey, e)
	require.NoError(t, err)

	_, err = tb.ScanRegexMatch(0, "[invalid", 10, func(e storage.Entry) bool {
		return true
	})
	require.Error(t, err)
}

func TestTable_Coefficient(t *testing.T) {
	tb := New(1024)
	require.Equal(t, uint64(0), tb.Coefficient())

	tb.SetCoefficient(42)
	require.Equal(t, uint64(42), tb.Coefficient())

	tb.SetCoefficient(0)
	require.Equal(t, uint64(0), tb.Coefficient())
}

func TestTable_ScanRegexMatch_SingleMatch(t *testing.T) {
	tb := New(1 << 20)
	for i := 0; i < 100; i++ {
		e := entry.New()
		key := fmt.Sprintf("key-%d", i)
		data := []byte(fmt.Sprintf("value-%d", i))
		hkey := xxhash.Sum64String(key)
		e.SetKey(key)
		e.SetValue(data)

		err := tb.Put(hkey, e)
		require.NoError(t, err)
	}

	e := entry.New()
	e.SetKey("even:200")
	e.SetTTL(123123)
	e.SetValue([]byte("my-value"))
	e.SetTimestamp(time.Now().UnixNano())
	hkey := xxhash.Sum64([]byte(e.Key()))
	err := tb.Put(hkey, e)
	require.NoError(t, err)

	var num int
	var count int
	var cursor uint64
	for {
		num++
		cursor, err = tb.ScanRegexMatch(cursor, "even:", 10, func(e storage.Entry) bool {
			count++
			require.Equal(t, "even:200", e.Key())
			require.Equal(t, "my-value", string(e.Value()))
			return true
		})
		require.NoError(t, err)
		if cursor == 0 {
			break
		}
	}

	require.Equal(t, 1, num)
	require.Equal(t, 1, count)
}
