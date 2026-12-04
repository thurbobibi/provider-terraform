/*
Copyright 2026 The Crossplane Authors.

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

package sharding

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"k8s.io/utils/ptr"
)

const (
	rsUID    types.UID = "rs-uid"
	otherUID types.UID = "other-rs-uid"
)

type podModifier func(*corev1.Pod)

func withDeletionTimestamp() podModifier {
	return func(p *corev1.Pod) {
		now := metav1.Now()
		p.DeletionTimestamp = &now
	}
}

func withPhase(ph corev1.PodPhase) podModifier {
	return func(p *corev1.Pod) { p.Status.Phase = ph }
}

func withoutController() podModifier {
	return func(p *corev1.Pod) { p.OwnerReferences[0].Controller = nil }
}

func pod(name string, owner types.UID, m ...podModifier) *corev1.Pod {
	p := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1",
				Kind:       "ReplicaSet",
				Name:       "provider-terraform-abc",
				UID:        owner,
				Controller: ptr.To(true),
			}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	for _, fn := range m {
		fn(p)
	}
	return p
}

func TestComputeShard(t *testing.T) {
	type want struct {
		index int
		total int
	}

	cases := map[string]struct {
		reason  string
		pods    []*corev1.Pod
		podName string
		want    want
	}{
		"SingleReplica": {
			reason:  "A lone replica owns shard 0 of 1.",
			pods:    []*corev1.Pod{pod("p-a", rsUID)},
			podName: "p-a",
			want:    want{index: 0, total: 1},
		},
		"SortedByName": {
			reason:  "Replicas are indexed by name order, regardless of list order.",
			pods:    []*corev1.Pod{pod("p-c", rsUID), pod("p-a", rsUID), pod("p-b", rsUID)},
			podName: "p-b",
			want:    want{index: 1, total: 3},
		},
		"IgnoresOtherOwners": {
			reason:  "Pods controlled by another ReplicaSet, e.g. during a rollout, are not counted.",
			pods:    []*corev1.Pod{pod("p-a", otherUID), pod("p-b", rsUID), pod("p-c", rsUID)},
			podName: "p-c",
			want:    want{index: 1, total: 2},
		},
		"IgnoresNonController": {
			reason:  "An owner reference that is not the controller does not count.",
			pods:    []*corev1.Pod{pod("p-a", rsUID, withoutController()), pod("p-b", rsUID)},
			podName: "p-b",
			want:    want{index: 0, total: 1},
		},
		"IgnoresTerminating": {
			reason:  "Pods being deleted are not counted.",
			pods:    []*corev1.Pod{pod("p-a", rsUID, withDeletionTimestamp()), pod("p-b", rsUID)},
			podName: "p-b",
			want:    want{index: 0, total: 1},
		},
		"IgnoresTerminated": {
			reason:  "Evicted (failed) and completed pods are not counted.",
			pods:    []*corev1.Pod{pod("p-a", rsUID, withPhase(corev1.PodFailed)), pod("p-b", rsUID, withPhase(corev1.PodSucceeded)), pod("p-c", rsUID)},
			podName: "p-c",
			want:    want{index: 0, total: 1},
		},
		"CountsPending": {
			reason:  "Pending pods are counted, so a scale up is seen consistently by all replicas.",
			pods:    []*corev1.Pod{pod("p-a", rsUID, withPhase(corev1.PodPending)), pod("p-b", rsUID)},
			podName: "p-b",
			want:    want{index: 1, total: 2},
		},
		"SelfNotFound": {
			reason:  "The index is -1 if this pod is not among the active pods.",
			pods:    []*corev1.Pod{pod("p-a", rsUID), pod("p-b", rsUID, withDeletionTimestamp())},
			podName: "p-b",
			want:    want{index: -1, total: 1},
		},
		"NoPods": {
			reason:  "An empty list yields an unknown identity.",
			podName: "p-a",
			want:    want{index: -1, total: 0},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			index, total := ComputeShard(tc.pods, rsUID, tc.podName)
			got := want{index: index, total: total}
			if got != tc.want {
				t.Errorf("\n%s\nComputeShard(...): want %+v, got %+v", tc.reason, tc.want, got)
			}
		})
	}
}

func TestIsControlledBy(t *testing.T) {
	cases := map[string]struct {
		reason string
		obj    any
		want   bool
	}{
		"Controlled": {
			reason: "A pod controlled by the owner matches.",
			obj:    pod("p-a", rsUID),
			want:   true,
		},
		"OtherOwner": {
			reason: "A pod controlled by another owner does not match.",
			obj:    pod("p-a", otherUID),
			want:   false,
		},
		"Tombstone": {
			reason: "A deleted pod wrapped in a tombstone is unwrapped.",
			obj:    cache.DeletedFinalStateUnknown{Key: "ns/p-a", Obj: pod("p-a", rsUID)},
			want:   true,
		},
		"NotAPod": {
			reason: "Anything other than a pod does not match.",
			obj:    &corev1.ConfigMap{},
			want:   false,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if got := isControlledBy(tc.obj, rsUID); got != tc.want {
				t.Errorf("\n%s\nisControlledBy(...): want %t, got %t", tc.reason, tc.want, got)
			}
		})
	}
}
