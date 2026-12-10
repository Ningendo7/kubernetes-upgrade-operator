/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package k8sutil

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// GetNode fetches a single Node by name.
func GetNode(ctx context.Context, c client.Client, name string) (*corev1.Node, error) {
	var node corev1.Node
	if err := c.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
		return nil, fmt.Errorf("getting node %q: %w", name, err)
	}

	return &node, nil
}

// IsNodeReady reports whether node's NodeReady condition is True.
func IsNodeReady(node *corev1.Node) bool {
	cond := readyCondition(node)
	return cond != nil && cond.Status == corev1.ConditionTrue
}

// NodeNotReadyReason returns a human-readable explanation for why a node
// is not ready, or "" if it is ready.
func NodeNotReadyReason(node *corev1.Node) string {
	cond := readyCondition(node)
	if cond == nil {
		return "node has not reported a Ready condition yet"
	}
	if cond.Status == corev1.ConditionTrue {
		return ""
	}
	return fmt.Sprintf("condition Ready is %s: %s - %s", cond.Status, cond.Reason, cond.Message)
}

func readyCondition(node *corev1.Node) *corev1.NodeCondition {
	for i := range node.Status.Conditions {
		if node.Status.Conditions[i].Type == corev1.NodeReady {
			return &node.Status.Conditions[i]
		}
	}
	return nil
}

// Sightings remembers when this process first saw each wait, by the
// monotonic reading time.Now carries, so a wait measured with it is immune
// to the wall clock. A timestamp in the API was written by some machine's
// wall clock: a kubelet's, another operator replica's, or this process's
// own before an NTP step. Measured against this process's wall clock, it
// can make a wait expire the moment it is seen, or run on long after it
// should have ended. A restart forgets what was seen, which only makes a
// wait start again. The zero value is ready to use.
type Sightings struct {
	mu        sync.Mutex
	seen      map[string]sighting
	lastSweep time.Time
}

type sighting struct{ first, last time.Time }

// Entries not looked at for sightingsIdle are dropped, so keys of waits
// that ended without Clear do not pile up. It is far longer than any wait
// measured with Sightings, some of which are looked at only now and then
// (a Job that goes missing again an hour after it was created again); one
// dropped anyway only starts again.
const (
	sightingsIdle       = 24 * time.Hour
	sightingsSweepEvery = time.Hour
)

// SeenFor records that key's wait holds at now, and returns how long it
// has held without a break.
func (s *Sightings) SeenFor(key string, now time.Time) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seen == nil {
		s.seen = map[string]sighting{}
	}
	if now.Sub(s.lastSweep) > sightingsSweepEvery {
		for k, v := range s.seen {
			if now.Sub(v.last) > sightingsIdle {
				delete(s.seen, k)
			}
		}
		s.lastSweep = now
	}
	v, ok := s.seen[key]
	if !ok {
		v.first = now
	}
	v.last = now
	s.seen[key] = v
	return now.Sub(v.first)
}

// Clear records that key's wait no longer holds.
func (s *Sightings) Clear(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.seen, key)
}

// Since returns how long ago stamp was, as far as this process can tell:
// its age by the wall clock, but never more than this process has itself
// seen the wait that key and stamp name. A new stamp is a new wait.
func (s *Sightings) Since(key string, stamp, now time.Time) time.Duration {
	seen := s.SeenFor(key+"@"+strconv.FormatInt(stamp.Unix(), 10), now)
	return min(now.Sub(stamp), seen)
}

// NodeIsAtVersion reports whether the node's kubelet is running exactly targetVersion.
func NodeIsAtVersion(node *corev1.Node, targetVersion string) (bool, error) {
	cmp, err := CompareVersions(node.Status.NodeInfo.KubeletVersion, targetVersion)
	if err != nil {
		return false, err
	}
	return cmp == 0, nil
}
