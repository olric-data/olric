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

func (r *RoutingTable) AddCallback(f func()) {
	r.callbackMtx.Lock()
	defer r.callbackMtx.Unlock()

	r.callbacks = append(r.callbacks, f)
}

// runCallbacksInBackground runs the callbacks in a goroutine that Shutdown
// waits for, unless the routing table is already shutting down. Command
// handlers call it, and wg doesn't track them, so wgMtx keeps their wg.Add
// from racing with Shutdown's wg.Wait.
func (r *RoutingTable) runCallbacksInBackground() {
	r.wgMtx.RLock()
	defer r.wgMtx.RUnlock()
	select {
	case <-r.ctx.Done():
		return
	default:
	}
	r.wg.Add(1)
	go r.runCallbacks()
}

func (r *RoutingTable) runCallbacks() {
	defer r.wg.Done()

	r.callbackMtx.Lock()
	defer r.callbackMtx.Unlock()

	for _, f := range r.callbacks {
		select {
		case <-r.ctx.Done():
			return
		default:
		}
		f()
	}
}
