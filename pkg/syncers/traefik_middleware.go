// Package syncers implements vcluster plugin syncers for CRDs that the built-in
// syncer does not handle. The Traefik middleware syncer watches Middleware CRDs
// created inside the virtual cluster (e.g. by TrueCharts Helm charts) and
// replicates them to the host cluster so that the host-side Traefik ingress
// controller can reference them.
package syncers

import (
	"fmt"

	"github.com/loft-sh/vcluster/pkg/patcher"
	"github.com/loft-sh/vcluster/pkg/syncer"
	"github.com/loft-sh/vcluster/pkg/syncer/synccontext"
	synctypes "github.com/loft-sh/vcluster/pkg/syncer/types"
	"github.com/loft-sh/vcluster/pkg/util/translate"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const syncerName = "traefik-middleware-syncer"

// middlewareGVK is the GVK for traefik.io/v1alpha1 Middleware.
var middlewareGVK = schema.GroupVersionKind{
	Group:   "traefik.io",
	Version: "v1alpha1",
	Kind:    "Middleware",
}

// NewTraefikMiddlewareSyncer creates a syncer that replicates Traefik Middleware
// CRDs from the virtual cluster to the host cluster.
func NewTraefikMiddlewareSyncer(ctx *synccontext.RegisterContext) synctypes.Base {
	return &traefikMiddlewareSyncer{
		targetNS: ctx.CurrentNamespace,
	}
}

// traefikMiddlewareSyncer implements synctypes.Syncer for Traefik Middleware CRDs.
type traefikMiddlewareSyncer struct {
	targetNS string
}

// --- synctypes.Base / Object ---

func (s *traefikMiddlewareSyncer) Name() string { return syncerName }

func (s *traefikMiddlewareSyncer) Resource() client.Object {
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(middlewareGVK)
	return obj
}

// --- synctypes.OptionsProvider ---

var _ synctypes.OptionsProvider = &traefikMiddlewareSyncer{}

func (s *traefikMiddlewareSyncer) Options() *synctypes.Options {
	return &synctypes.Options{ObjectCaching: true}
}

// --- synctypes.Syncer ---

var _ synctypes.Syncer = &traefikMiddlewareSyncer{}

func (s *traefikMiddlewareSyncer) Syncer() synctypes.Sync[client.Object] {
	return syncer.ToGenericSyncer(s)
}

// --- synccontext.Mapper (required by synctypes.Syncer) ---

func (s *traefikMiddlewareSyncer) GroupVersionKind() schema.GroupVersionKind {
	return middlewareGVK
}

func (s *traefikMiddlewareSyncer) Migrate(_ *synccontext.RegisterContext, _ synccontext.Mapper) error {
	return nil
}

func (s *traefikMiddlewareSyncer) VirtualToHost(_ *synccontext.SyncContext, req types.NamespacedName, _ client.Object) types.NamespacedName {
	// Every vcluster namespace maps into one host namespace, and Traefik
	// resolves a middleware annotation as <namespace>-<name>@kubernetescrd.
	// Prefixing the virtual namespace keeps that reference stable from inside
	// the vcluster ("apps-my-mw@kubernetescrd") without leaking the vcluster
	// name into the app's manifests.
	return types.NamespacedName{
		Name:      req.Namespace + "-" + req.Name,
		Namespace: s.targetNS,
	}
}

func (s *traefikMiddlewareSyncer) HostToVirtual(_ *synccontext.SyncContext, req types.NamespacedName, pObj client.Object) types.NamespacedName {
	if pObj != nil {
		pAnnotations := pObj.GetAnnotations()
		if pAnnotations != nil && pAnnotations[translate.NameAnnotation] != "" {
			return types.NamespacedName{
				Namespace: pAnnotations[translate.NamespaceAnnotation],
				Name:      pAnnotations[translate.NameAnnotation],
			}
		}
	}
	return types.NamespacedName{}
}

func (s *traefikMiddlewareSyncer) IsManaged(ctx *synccontext.SyncContext, pObj client.Object) (bool, error) {
	if !translate.Default.IsManaged(ctx, pObj) {
		return false, nil
	}
	return true, nil
}

// --- Sync methods ---

func (s *traefikMiddlewareSyncer) translateToHost(vObj *unstructured.Unstructured) *unstructured.Unstructured {
	hostNN := s.VirtualToHost(nil, types.NamespacedName{
		Name:      vObj.GetName(),
		Namespace: vObj.GetNamespace(),
	}, vObj)

	// HostMetadata copies the VIRTUAL object and records its identity in the
	// vcluster annotations. Passing an already-renamed copy would store the
	// host name/namespace as the virtual ones, so HostToVirtual could never
	// find the source again and the syncer would delete the host copy as soon
	// as it reconciled it.
	pObj := translate.HostMetadata(vObj, hostNN)

	// The host controller owns status; a stale virtual status must not be
	// written into the host object.
	unstructured.RemoveNestedField(pObj.Object, "status")
	return pObj
}

func (s *traefikMiddlewareSyncer) SyncToHost(ctx *synccontext.SyncContext, event *synccontext.SyncToHostEvent[*unstructured.Unstructured]) (ctrl.Result, error) {
	if event.HostOld != nil {
		return patcher.DeleteVirtualObject(ctx, event.Virtual, event.HostOld, "host object was deleted")
	}
	pObj := s.translateToHost(event.Virtual)
	return patcher.CreateHostObject(ctx, event.Virtual, pObj, nil, false)
}

func (s *traefikMiddlewareSyncer) Sync(ctx *synccontext.SyncContext, event *synccontext.SyncEvent[*unstructured.Unstructured]) (_ ctrl.Result, retErr error) {
	patch, err := patcher.NewSyncerPatcher(ctx, event.Host, event.Virtual)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("new syncer patcher: %w", err)
	}
	defer func() {
		if err := patch.Patch(ctx, event.Host, event.Virtual); err != nil {
			retErr = fmt.Errorf("patch: %w", err)
		}
	}()

	desired := s.translateToHost(event.Virtual)

	if !labelsEqual(event.Host.GetLabels(), desired.GetLabels()) {
		event.Host.SetLabels(desired.GetLabels())
	}
	if !labelsEqual(event.Host.GetAnnotations(), desired.GetAnnotations()) {
		event.Host.SetAnnotations(desired.GetAnnotations())
	}

	hostSpec, _, _ := unstructured.NestedMap(event.Host.Object, "spec")
	desiredSpec, _, _ := unstructured.NestedMap(desired.Object, "spec")
	if !specEqual(hostSpec, desiredSpec) {
		_ = unstructured.SetNestedMap(event.Host.Object, desiredSpec, "spec")
	}

	return ctrl.Result{}, nil
}

func (s *traefikMiddlewareSyncer) SyncToVirtual(ctx *synccontext.SyncContext, event *synccontext.SyncToVirtualEvent[*unstructured.Unstructured]) (ctrl.Result, error) {
	return patcher.DeleteHostObject(ctx, event.Host, event.VirtualOld, "virtual object was deleted")
}

func labelsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}

func specEqual(a, b map[string]interface{}) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if fmt.Sprintf("%v", b[k]) != fmt.Sprintf("%v", v) {
			return false
		}
	}
	return true
}
