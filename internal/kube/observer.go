// Package kube reads the actual replica count of a ScaledObject's target, so
// the logs show what the scaler asked for next to what is really running.
// It uses the in-cluster service account and plain HTTP to stay dependency-free.
// Requires RBAC "get" on scaledobjects.keda.sh and deployments.apps.
package kube

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"sync"
	"time"
)

const saDir = "/var/run/secrets/kubernetes.io/serviceaccount"

// Observation is the state of a scale target.
type Observation struct {
	Kind      string `json:"kind"`
	Name      string `json:"name"`
	Desired   int32  `json:"specReplicas"`
	Current   int32  `json:"statusReplicas"`
	Ready     int32  `json:"readyReplicas"`
	Available int32  `json:"availableReplicas"`
}

// Observer queries the Kubernetes API.
type Observer struct {
	base   string
	client *http.Client

	mu      sync.Mutex
	targets map[string]string // ns/scaledobject -> deployment name
}

// InCluster creates an Observer from the pod's service account.
func InCluster() (*Observer, error) {
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, errors.New("not running in a cluster")
	}
	ca, err := os.ReadFile(saDir + "/ca.crt")
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid service account CA")
	}
	return &Observer{
		base: "https://" + net.JoinHostPort(host, port),
		client: &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
		}},
		targets: map[string]string{},
	}, nil
}

// Observe returns the replica state of the Deployment targeted by the ScaledObject.
func (o *Observer) Observe(ctx context.Context, namespace, scaledObject string) (Observation, error) {
	key := namespace + "/" + scaledObject
	o.mu.Lock()
	target, ok := o.targets[key]
	o.mu.Unlock()
	if !ok {
		var so struct {
			Spec struct {
				ScaleTargetRef struct {
					Kind string `json:"kind"`
					Name string `json:"name"`
				} `json:"scaleTargetRef"`
			} `json:"spec"`
		}
		if err := o.get(ctx, fmt.Sprintf("/apis/keda.sh/v1alpha1/namespaces/%s/scaledobjects/%s",
			url.PathEscape(namespace), url.PathEscape(scaledObject)), &so); err != nil {
			return Observation{}, err
		}
		if k := so.Spec.ScaleTargetRef.Kind; k != "" && k != "Deployment" {
			return Observation{}, fmt.Errorf("observing %s targets is not supported", k)
		}
		target = so.Spec.ScaleTargetRef.Name
		o.mu.Lock()
		o.targets[key] = target
		o.mu.Unlock()
	}
	var d struct {
		Spec struct {
			Replicas *int32 `json:"replicas"`
		} `json:"spec"`
		Status struct {
			Replicas          int32 `json:"replicas"`
			ReadyReplicas     int32 `json:"readyReplicas"`
			AvailableReplicas int32 `json:"availableReplicas"`
		} `json:"status"`
	}
	if err := o.get(ctx, fmt.Sprintf("/apis/apps/v1/namespaces/%s/deployments/%s",
		url.PathEscape(namespace), url.PathEscape(target)), &d); err != nil {
		return Observation{}, err
	}
	obs := Observation{Kind: "Deployment", Name: target, Current: d.Status.Replicas,
		Ready: d.Status.ReadyReplicas, Available: d.Status.AvailableReplicas}
	if d.Spec.Replicas != nil {
		obs.Desired = *d.Spec.Replicas
	}
	return obs, nil
}

func (o *Observer) get(ctx context.Context, path string, out any) error {
	token, err := os.ReadFile(saDir + "/token") // re-read: projected tokens rotate
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, o.base+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+string(token))
	req.Header.Set("Accept", "application/json")
	res, err := o.client.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return fmt.Errorf("GET %s: HTTP %d", path, res.StatusCode)
	}
	return json.NewDecoder(res.Body).Decode(out)
}
