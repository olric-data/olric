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
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/olric-data/olric/internal/cluster/partitions"
	"golang.org/x/sync/semaphore"
)

const (
	// maxCompactionIterations caps the number of Compaction calls made for a
	// single fragment during one callCompactionOnFragment invocation. A healthy
	// fragment converges in a few rounds; the cap only keeps a pathological
	// fragment from blocking triggerCompaction indefinitely.
	maxCompactionIterations = 100_000

	// maxNoProgressIterations is the number of consecutive Compaction calls that
	// may leave Allocated, Inuse, Garbage and NumTables unchanged before the
	// fragment is treated as stuck. Three rounds are enough in practice: a
	// successful eviction changes at least one of them.
	maxNoProgressIterations = 3
)

func (s *Service) callCompactionOnFragment(f *fragment) bool {
	var (
		prevAllocated, prevInuse, prevGarbage int
		prevTables                            int
		noProgress                            int
	)

	for i := 0; ; i++ {
		// Give up if the fragment never converges.
		if i >= maxCompactionIterations {
			s.log.V(2).Printf("[WARN] compaction did not converge after %d iterations, skipping fragment", i)
			return true
		}

		f.Lock()
		done, err := f.Compaction()
		if err != nil {
			f.Unlock()
			// Continue
			return true
		}
		f.Unlock()

		if done {
			return true
		}

		stats := f.Stats()
		if stats.Allocated == prevAllocated &&
			stats.Inuse == prevInuse &&
			stats.Garbage == prevGarbage &&
			stats.NumTables == prevTables {
			noProgress++
			// Give up if Compaction keeps reporting work but no counter changes.
			if noProgress >= maxNoProgressIterations {
				s.log.V(2).Printf(
					"[WARN] compaction made no progress (tables=%d inuse=%d garbage=%d), skipping fragment",
					stats.NumTables, stats.Inuse, stats.Garbage)
				return true
			}
		} else {
			noProgress = 0
		}
		prevAllocated, prevInuse, prevGarbage, prevTables =
			stats.Allocated, stats.Inuse, stats.Garbage, stats.NumTables

		select {
		case <-s.ctx.Done():
			// Break
			return false
		case <-time.After(time.Millisecond):
		}
	}
}

func (s *Service) doCompaction(partID uint64) {
	compaction := func(part *partitions.Partition) {
		part.Map().Range(func(name, tmp interface{}) bool {
			if !strings.HasPrefix(name.(string), "dmap.") {
				// Continue. This fragment belongs to a different data structure.
				return true
			}

			f := tmp.(*fragment)
			return s.callCompactionOnFragment(f)
		})
	}

	part := s.primary.PartitionByID(partID)
	compaction(part)

	backup := s.backup.PartitionByID(partID)
	compaction(backup)
}

func (s *Service) triggerCompaction() {
	var wg sync.WaitGroup

	// NumCPU returns the number of logical CPUs usable by the current process.
	//
	// The set of available CPUs is checked by querying the operating system
	// at process startup. Changes to operating system CPU allocation after
	// process startup are not reflected.
	numWorkers := runtime.NumCPU()
	sem := semaphore.NewWeighted(int64(numWorkers))
	for partID := uint64(0); partID < s.config.PartitionCount; partID++ {
		select {
		case <-s.ctx.Done():
			break
		default:
		}

		if err := sem.Acquire(s.ctx, 1); err != nil {
			if err != context.Canceled {
				s.log.V(3).Printf("[ERROR] Failed to acquire semaphore for DMap compaction: %v", err)
			}
			continue
		}

		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			defer sem.Release(1)
			s.doCompaction(id)
		}(partID)
	}

	wg.Wait()
}

func (s *Service) compactionWorker() {
	defer s.wg.Done()

	timer := time.NewTimer(s.config.DMaps.TriggerCompactionInterval)
	defer timer.Stop()

	for {
		timer.Reset(s.config.DMaps.TriggerCompactionInterval)
		select {
		case <-timer.C:
			s.triggerCompaction()
		case <-s.ctx.Done():
			return
		}
	}
}
