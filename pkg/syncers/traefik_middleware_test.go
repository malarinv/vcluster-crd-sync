package syncers

import (
	"testing"

	"github.com/loft-sh/vcluster/pkg/util/translate"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

func TestTranslateToHostKeepsVirtualIdentity(t *testing.T) {
	s := &traefikMiddlewareSyncer{targetNS: "host-ns"}

	vObj := &unstructured.Unstructured{}
	vObj.SetAPIVersion("traefik.io/v1alpha1")
	vObj.SetKind("Middleware")
	vObj.SetName("ztest-mw")
	vObj.SetNamespace("apps")
	vObj.SetUID("virtual-uid")
	vObj.SetResourceVersion("42")
	if err := unstructured.SetNestedMap(vObj.Object, map[string]any{"headers": map[string]any{}}, "spec"); err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedMap(vObj.Object, map[string]any{"synced": true}, "status"); err != nil {
		t.Fatal(err)
	}

	pObj := s.translateToHost(vObj)

	if pObj.GetNamespace() != "host-ns" {
		t.Fatalf("host namespace = %q, want host-ns", pObj.GetNamespace())
	}
	if pObj.GetName() != "apps-ztest-mw" {
		t.Fatalf("host name = %q, want apps-ztest-mw", pObj.GetName())
	}
	annotations := pObj.GetAnnotations()
	if got := annotations[translate.NameAnnotation]; got != "ztest-mw" {
		t.Fatalf("%s = %q, want ztest-mw", translate.NameAnnotation, got)
	}
	if got := annotations[translate.NamespaceAnnotation]; got != "apps" {
		t.Fatalf("%s = %q, want apps", translate.NamespaceAnnotation, got)
	}
	if got := annotations[translate.UIDAnnotation]; got != "virtual-uid" {
		t.Fatalf("%s = %q, want virtual-uid", translate.UIDAnnotation, got)
	}
	if pObj.GetResourceVersion() != "" {
		t.Fatalf("host resourceVersion = %q, want empty", pObj.GetResourceVersion())
	}
	if _, found, _ := unstructured.NestedMap(pObj.Object, "status"); found {
		t.Fatal("host object kept the virtual status")
	}
	if _, found, _ := unstructured.NestedMap(pObj.Object, "spec"); !found {
		t.Fatal("host object lost the spec")
	}

	vReq := s.HostToVirtual(nil, types.NamespacedName{Name: pObj.GetName(), Namespace: pObj.GetNamespace()}, pObj)
	if vReq.Name != "ztest-mw" || vReq.Namespace != "apps" {
		t.Fatalf("HostToVirtual() = %s, want apps/ztest-mw", vReq)
	}
}
