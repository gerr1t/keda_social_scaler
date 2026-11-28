package kube

import (
	"context"
	"fmt"
	"net/url"
	"strings"
	"sync"
)

// Observation is the state of a scale target.
type Observation struct {
	Kind      string `json:"kind"`
	Name      string `json:"name"`
	Desired   int32  `json:"specReplicas"`
	Current   int32  `json:"statusReplicas"`
	Ready     int32  `json:"readyReplicas"`
	Available int32  `json:"availableReplicas"`
}

// Observer reads the actual replica count of a ScaledObject's target, so the
// logs show what the scaler asked for next to what is really running.
//
// Deployments and StatefulSets are read in full (including ready replicas);
// other kinds through their scale subresource. Requires RBAC "get" on
// scaledobjects.keda.sh and on the targets (or their /scale subresource).
type Observer struct {
	c *Client

	mu      sync.Mutex
	targets map[string]target // ns/scaledobject -> target
}

type target struct {
	group, version, resource, kind, name string
}

// NewObserver creates an observer.
func NewObserver(c *Client) *Observer {
	return &Observer{c: c, targets: map[string]target{}}
}

// Observe returns the replica state of the target of a ScaledObject.
func (o *Observer) Observe(ctx context.Context, namespace, scaledObject string) (Observation, error) {
	key := namespace + "/" + scaledObject
	o.mu.Lock()
	t, ok := o.targets[key]
	o.mu.Unlock()
	if !ok {
		var so struct {
			Spec struct {
				ScaleTargetRef struct {
					APIVersion string `json:"apiVersion"`
					Kind       string `json:"kind"`
					Name       string `json:"name"`
				} `json:"scaleTargetRef"`
			} `json:"spec"`
		}
		if err := o.c.Do(ctx, "GET", fmt.Sprintf("/apis/keda.sh/v1alpha1/namespaces/%s/scaledobjects/%s",
			url.PathEscape(namespace), url.PathEscape(scaledObject)), nil, &so); err != nil {
			return Observation{}, err
		}
		ref := so.Spec.ScaleTargetRef
		t = resolveTarget(ref.APIVersion, ref.Kind, ref.Name)
		o.mu.Lock()
		o.targets[key] = t
		o.mu.Unlock()
	}

	base := "/apis/" + t.group + "/" + t.version
	if t.group == "" {
		base = "/api/" + t.version
	}
	path := fmt.Sprintf("%s/namespaces/%s/%s/%s", base, url.PathEscape(namespace), t.resource, url.PathEscape(t.name))
	obs := Observation{Kind: t.kind, Name: t.name}

	if t.group == "apps" && (t.kind == "Deployment" || t.kind == "StatefulSet") {
		var w struct {
			Spec struct {
				Replicas *int32 `json:"replicas"`
			} `json:"spec"`
			Status struct {
				Replicas          int32 `json:"replicas"`
				ReadyReplicas     int32 `json:"readyReplicas"`
				AvailableReplicas int32 `json:"availableReplicas"`
			} `json:"status"`
		}
		if err := o.c.Do(ctx, "GET", path, nil, &w); err != nil {
			return Observation{}, err
		}
		obs.Current, obs.Ready, obs.Available = w.Status.Replicas, w.Status.ReadyReplicas, w.Status.AvailableReplicas
		if w.Spec.Replicas != nil {
			obs.Desired = *w.Spec.Replicas
		}
		return obs, nil
	}

	var sc struct {
		Spec struct {
			Replicas int32 `json:"replicas"`
		} `json:"spec"`
		Status struct {
			Replicas int32 `json:"replicas"`
		} `json:"status"`
	}
	if err := o.c.Do(ctx, "GET", path+"/scale", nil, &sc); err != nil {
		return Observation{}, err
	}
	obs.Desired, obs.Current = sc.Spec.Replicas, sc.Status.Replicas
	return obs, nil
}

// resolveTarget maps a scaleTargetRef to an API path. KEDA defaults to
// apps/v1 Deployment. Resources are pluralised naively (lowercase + "s"),
// which holds for the built-in workload kinds and most CRDs.
func resolveTarget(apiVersion, kind, name string) target {
	if apiVersion == "" {
		apiVersion = "apps/v1"
	}
	if kind == "" {
		kind = "Deployment"
	}
	group, version, ok := strings.Cut(apiVersion, "/")
	if !ok {
		group, version = "", apiVersion
	}
	return target{group: group, version: version, resource: strings.ToLower(kind) + "s", kind: kind, name: name}
}
