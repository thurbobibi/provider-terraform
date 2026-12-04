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
	"time"

	"github.com/crossplane/crossplane-runtime/v2/pkg/errors"
	"github.com/crossplane/crossplane-runtime/v2/pkg/logging"
	"github.com/crossplane/crossplane-runtime/v2/pkg/resource"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	errGetObject = "cannot get object to determine its shard"

	// defaultUnknownIdentityRequeue is how long to wait before retrying
	// a request while this replica's identity is not yet known.
	defaultUnknownIdentityRequeue = 30 * time.Second

	// defaultNotOwnedRequeue is how long to wait before checking again
	// whether a request is owned by this replica. Ownership changes when
	// the number of replicas changes.
	defaultNotOwnedRequeue = 10 * time.Minute
)

// A Reconciler only passes requests to the wrapped reconciler if the
// requested object belongs to this replica's shard. An object belongs to the
// shard whose index is the hash of its UID modulo the number of replicas.
type Reconciler struct {
	kube     client.Reader
	identity Identity
	newObj   func() client.Object
	inner    reconcile.Reconciler
	log      logging.Logger

	unknownRequeue  time.Duration
	notOwnedRequeue time.Duration
}

// A ReconcilerOption configures a Reconciler.
type ReconcilerOption func(*Reconciler)

// WithLogger sets the logger used by the Reconciler.
func WithLogger(l logging.Logger) ReconcilerOption {
	return func(r *Reconciler) {
		r.log = l
	}
}

// WithNotOwnedRequeue sets how long to wait before checking again whether an
// object not owned by this replica has become owned by it, for example after
// a replica was removed. Use the poll interval so ownership changes are
// picked up as quickly as drift would be.
func WithNotOwnedRequeue(d time.Duration) ReconcilerOption {
	return func(r *Reconciler) {
		if d > 0 {
			r.notOwnedRequeue = d
		}
	}
}

// NewReconciler wraps the supplied reconciler so that it only reconciles
// objects belonging to this replica's shard. newObj must return an empty
// object of the kind being reconciled. If id is nil sharding is disabled and
// inner is returned as is.
func NewReconciler(kube client.Reader, id Identity, newObj func() client.Object, inner reconcile.Reconciler, o ...ReconcilerOption) reconcile.Reconciler {
	if id == nil {
		return inner
	}
	r := &Reconciler{
		kube:            kube,
		identity:        id,
		newObj:          newObj,
		inner:           inner,
		log:             logging.NewNopLogger(),
		unknownRequeue:  defaultUnknownIdentityRequeue,
		notOwnedRequeue: defaultNotOwnedRequeue,
	}
	for _, fn := range o {
		fn(r)
	}
	return r
}

// Reconcile passes the request to the wrapped reconciler if the requested
// object belongs to this replica's shard, and requeues it otherwise.
func (r *Reconciler) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	index, total := r.identity.Shard()
	log := r.log.WithValues("request", req, "index", index, "replicas", total)

	if index < 0 || total < 1 {
		log.Debug("Skipping reconciliation", "reason", "shard identity of this replica is not known yet")
		return reconcile.Result{RequeueAfter: r.unknownRequeue}, nil
	}

	obj := r.newObj()
	if err := r.kube.Get(ctx, req.NamespacedName, obj); err != nil {
		return reconcile.Result{}, errors.Wrap(resource.IgnoreNotFound(err), errGetObject)
	}

	if HashAndModulo(string(obj.GetUID()), total) != index {
		log.Debug("Skipping reconciliation", "reason", "object belongs to another replica")
		return reconcile.Result{RequeueAfter: r.notOwnedRequeue}, nil
	}

	log.Debug("Reconciling", "reason", "object belongs to this replica")
	return r.inner.Reconcile(ctx, req)
}
