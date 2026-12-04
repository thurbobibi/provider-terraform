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
	"context"
	"testing"
	"time"

	"github.com/crossplane/crossplane-runtime/v2/pkg/errors"
	"github.com/crossplane/crossplane-runtime/v2/pkg/test"
	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const objUID types.UID = "6b2f0a54-1c1e-4d4e-9d4b-8f7c1f0e2a11"

var innerResult = reconcile.Result{RequeueAfter: 42 * time.Second}

// innerReconciler records whether it was called.
type innerReconciler struct {
	called bool
}

func (i *innerReconciler) Reconcile(_ context.Context, _ reconcile.Request) (reconcile.Result, error) {
	i.called = true
	return innerResult, nil
}

func getWithUID(uid types.UID) test.MockGetFn {
	return test.NewMockGetFn(nil, func(obj client.Object) error {
		obj.SetUID(uid)
		return nil
	})
}

func TestReconcile(t *testing.T) {
	errBoom := errors.New("boom")
	owner := HashAndModulo(string(objUID), 3)
	notOwner := (owner + 1) % 3

	type want struct {
		result      reconcile.Result
		err         error
		innerCalled bool
	}

	cases := map[string]struct {
		reason string
		id     Identity
		get    test.MockGetFn
		opts   []ReconcilerOption
		want   want
	}{
		"UnknownIndex": {
			reason: "Requests are requeued while this replica's index is unknown.",
			id:     StaticIdentity{Index: -1, Total: 3},
			want:   want{result: reconcile.Result{RequeueAfter: defaultUnknownIdentityRequeue}},
		},
		"UnknownTotal": {
			reason: "Requests are requeued while the number of replicas is unknown.",
			id:     StaticIdentity{Index: 0, Total: 0},
			want:   want{result: reconcile.Result{RequeueAfter: defaultUnknownIdentityRequeue}},
		},
		"NotFound": {
			reason: "A deleted object is ignored.",
			id:     StaticIdentity{Index: 0, Total: 3},
			get:    test.NewMockGetFn(kerrors.NewNotFound(schema.GroupResource{}, "ws")),
			want:   want{result: reconcile.Result{}},
		},
		"GetError": {
			reason: "Errors getting the object are returned.",
			id:     StaticIdentity{Index: 0, Total: 3},
			get:    test.NewMockGetFn(errBoom),
			want:   want{result: reconcile.Result{}, err: errors.Wrap(errBoom, errGetObject)},
		},
		"NotOwned": {
			reason: "Objects belonging to another replica are requeued, not reconciled.",
			id:     StaticIdentity{Index: notOwner, Total: 3},
			get:    getWithUID(objUID),
			want:   want{result: reconcile.Result{RequeueAfter: defaultNotOwnedRequeue}},
		},
		"NotOwnedCustomRequeue": {
			reason: "The requeue interval for objects owned by other replicas is configurable.",
			id:     StaticIdentity{Index: notOwner, Total: 3},
			get:    getWithUID(objUID),
			opts:   []ReconcilerOption{WithNotOwnedRequeue(5 * time.Minute)},
			want:   want{result: reconcile.Result{RequeueAfter: 5 * time.Minute}},
		},
		"Owned": {
			reason: "Objects belonging to this replica are passed to the wrapped reconciler.",
			id:     StaticIdentity{Index: owner, Total: 3},
			get:    getWithUID(objUID),
			want:   want{result: innerResult, innerCalled: true},
		},
		"SingleReplica": {
			reason: "A single replica reconciles everything.",
			id:     StaticIdentity{Index: 0, Total: 1},
			get:    getWithUID(objUID),
			want:   want{result: innerResult, innerCalled: true},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			inner := &innerReconciler{}
			kube := &test.MockClient{MockGet: tc.get}
			r := NewReconciler(kube, tc.id, func() client.Object { return &corev1.ConfigMap{} }, inner, tc.opts...)

			got, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Name: "ws"}})
			if diff := cmp.Diff(tc.want.err, err, test.EquateErrors()); diff != "" {
				t.Errorf("\n%s\nReconcile(...): -want error, +got error:\n%s", tc.reason, diff)
			}
			if diff := cmp.Diff(tc.want.result, got); diff != "" {
				t.Errorf("\n%s\nReconcile(...): -want result, +got result:\n%s", tc.reason, diff)
			}
			if inner.called != tc.want.innerCalled {
				t.Errorf("\n%s\nReconcile(...): want inner reconciler called %t, got %t", tc.reason, tc.want.innerCalled, inner.called)
			}
		})
	}
}

func TestNewReconcilerDisabled(t *testing.T) {
	inner := &innerReconciler{}
	if got := NewReconciler(nil, nil, nil, inner); got != inner {
		t.Errorf("NewReconciler(...): with a nil Identity want the inner reconciler returned unchanged, got %T", got)
	}
}
