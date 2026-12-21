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

package discovery

import (
	"sync"

	"github.com/hashicorp/memberlist"
)

// eventDelegate keeps its own list of alive members and forwards the events to a channel.
//
// memberlist.Members returns pointers to the internal node structures, and memberlist
// updates them under its own lock. Reading a node's Meta through those pointers is a data
// race. memberlist calls the Notify* methods with that lock held, so it's safe to read
// the node there.
type eventDelegate struct {
	memberlist.ChannelEventDelegate

	mtx     sync.RWMutex
	members map[string]Member
}

func newEventDelegate() *eventDelegate {
	return &eventDelegate{
		members: make(map[string]Member),
	}
}

func (e *eventDelegate) store(n *memberlist.Node) {
	member, _ := NewMemberFromMetadata(n.Meta)

	e.mtx.Lock()
	defer e.mtx.Unlock()
	e.members[n.Name] = member
}

func (e *eventDelegate) remove(n *memberlist.Node) {
	e.mtx.Lock()
	defer e.mtx.Unlock()
	delete(e.members, n.Name)
}

// aliveMembers returns a copy of the alive members in no particular order.
func (e *eventDelegate) aliveMembers() []Member {
	e.mtx.RLock()
	defer e.mtx.RUnlock()

	members := make([]Member, 0, len(e.members))
	for _, member := range e.members {
		members = append(members, member)
	}
	return members
}

// Sending to the channel may block, so the Notify* methods release mtx before they send.

// NotifyJoin records the new member and forwards the event.
func (e *eventDelegate) NotifyJoin(n *memberlist.Node) {
	e.store(n)
	e.ChannelEventDelegate.NotifyJoin(n)
}

// NotifyLeave removes the member and forwards the event.
func (e *eventDelegate) NotifyLeave(n *memberlist.Node) {
	e.remove(n)
	e.ChannelEventDelegate.NotifyLeave(n)
}

// NotifyUpdate replaces the member with its new metadata and forwards the event.
func (e *eventDelegate) NotifyUpdate(n *memberlist.Node) {
	e.store(n)
	e.ChannelEventDelegate.NotifyUpdate(n)
}

var _ memberlist.EventDelegate = (*eventDelegate)(nil)
