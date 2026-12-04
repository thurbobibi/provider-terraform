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
	"os"
	"sort"
	"strings"
	"sync"

	"github.com/crossplane/crossplane-runtime/v2/pkg/errors"
	"github.com/crossplane/crossplane-runtime/v2/pkg/logging"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	ctrl "sigs.k8s.io/controller-runtime"
)

// Environment variables used to discover the identity of this replica. They
// are expected to be populated using the Kubernetes downward API.
const (
	EnvPodName      = "POD_NAME"
	EnvPodNamespace = "POD_NAMESPACE"
)

const (
	errEnvNotSet        = EnvPodNamespace + " or " + EnvPodName + " environment variable is not set"
	errNewClientset     = "cannot create Kubernetes clientset"
	errGetPod           = "cannot get the provider pod"
	errNoController     = "the provider pod has no controller owner reference (expected a ReplicaSet)"
	errAddEventHandler  = "cannot add pod informer event handler"
	errAddRunnable      = "cannot add pod informer to manager"
	errListPods         = "cannot list provider pods"
	msgIdentityComputed = "Shard identity updated"
)

// An Identity reports which shard this provider replica is responsible for.
type Identity interface {
	// Shard returns the index of this replica and the total number of
	// replicas. The index is negative while the identity is unknown.
	Shard() (index, total int)
}

// A StaticIdentity is an Identity that never changes. It is mostly useful
// for testing.
type StaticIdentity struct {
	Index int
	Total int
}

// Shard returns the static index and total.
func (s StaticIdentity) Shard() (int, int) {
	return s.Index, s.Total
}

// podIdentity is an Identity derived from the set of running pods that share
// this pod's controller (i.e. its ReplicaSet). It is updated concurrently by
// informer event handlers and read by reconcilers.
type podIdentity struct {
	mu    sync.RWMutex
	index int
	total int
}

func (p *podIdentity) Shard() (int, int) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.index, p.total
}

func (p *podIdentity) set(index, total int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.index, p.total = index, total
}

// Setup returns an Identity for the current provider pod, and adds a
// runnable to the supplied manager that keeps it up to date by watching the
// pods owned by the same ReplicaSet.
//
// The pod's name and namespace are read from the POD_NAME and POD_NAMESPACE
// environment variables. The provider's service account must be allowed to
// get, list and watch pods in its namespace.
func Setup(mgr ctrl.Manager, log logging.Logger) (Identity, error) {
	namespace := strings.TrimSpace(os.Getenv(EnvPodNamespace))
	podName := strings.TrimSpace(os.Getenv(EnvPodName))
	if namespace == "" || podName == "" {
		return nil, errors.New(errEnvNotSet)
	}

	cs, err := kubernetes.NewForConfig(mgr.GetConfig())
	if err != nil {
		return nil, errors.Wrap(err, errNewClientset)
	}

	pod, err := cs.CoreV1().Pods(namespace).Get(context.Background(), podName, metav1.GetOptions{})
	if err != nil {
		return nil, errors.Wrap(err, errGetPod)
	}
	owner := metav1.GetControllerOf(pod)
	if owner == nil {
		return nil, errors.New(errNoController)
	}

	id := &podIdentity{index: -1, total: -1}
	factory := informers.NewSharedInformerFactoryWithOptions(cs, 0, informers.WithNamespace(namespace))
	pods := factory.Core().V1().Pods()

	update := func(_ any) {
		all, err := pods.Lister().List(labels.Everything())
		if err != nil {
			log.Info(errListPods, "error", err)
			return
		}
		index, total := ComputeShard(all, owner.UID, podName)
		id.set(index, total)
		log.Debug(msgIdentityComputed, "pod", podName, "index", index, "replicas", total)
	}

	// The informer updates its store before notifying handlers, so the
	// lister already reflects the event being handled.
	if _, err := pods.Informer().AddEventHandler(cache.FilteringResourceEventHandler{
		FilterFunc: func(obj any) bool { return isControlledBy(obj, owner.UID) },
		Handler: cache.ResourceEventHandlerFuncs{
			AddFunc:    update,
			UpdateFunc: func(_, newObj any) { update(newObj) },
			DeleteFunc: update,
		},
	}); err != nil {
		return nil, errors.Wrap(err, errAddEventHandler)
	}

	if err := mgr.Add(&informerRunnable{factory: factory}); err != nil {
		return nil, errors.Wrap(err, errAddRunnable)
	}
	return id, nil
}

// ComputeShard returns the index of the named pod among the active pods
// controlled by owner, sorted by name, along with the number of such pods.
// The index is -1 if the named pod is not an active pod controlled by owner.
//
// A pod is active if it is not being deleted and has not terminated. Every
// replica computes the same ordering, so each one gets a distinct index.
func ComputeShard(pods []*corev1.Pod, owner types.UID, podName string) (index, total int) {
	names := make([]string, 0, len(pods))
	for _, p := range pods {
		if !isControlledBy(p, owner) || !isActive(p) {
			continue
		}
		names = append(names, p.GetName())
	}
	sort.Strings(names)

	index = -1
	for i, n := range names {
		if n == podName {
			index = i
			break
		}
	}
	return index, len(names)
}

func isActive(p *corev1.Pod) bool {
	if p.GetDeletionTimestamp() != nil {
		return false
	}
	// Evicted or completed pods linger without a deletion timestamp.
	return p.Status.Phase != corev1.PodFailed && p.Status.Phase != corev1.PodSucceeded
}

func isControlledBy(obj any, owner types.UID) bool {
	if t, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = t.Obj
	}
	p, ok := obj.(*corev1.Pod)
	if !ok {
		return false
	}
	c := metav1.GetControllerOf(p)
	return c != nil && c.UID == owner
}

// informerRunnable runs a shared informer factory for the lifetime of the
// manager. It runs on every replica, not only the leader.
type informerRunnable struct {
	factory informers.SharedInformerFactory
}

func (r *informerRunnable) Start(ctx context.Context) error {
	r.factory.Start(ctx.Done())
	r.factory.WaitForCacheSync(ctx.Done())
	<-ctx.Done()
	r.factory.Shutdown()
	return nil
}

func (r *informerRunnable) NeedLeaderElection() bool {
	return false
}
