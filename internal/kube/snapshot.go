package kube

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"

	"github.com/gerr1t/keda_social_scaler/internal/source"
)

const snapshotDataKey = "schedule.json"

// ConfigMapStore persists schedule snapshots as ConfigMaps in the scaler's
// namespace, one per provider account. Snapshots hold post ids, publish
// times, statuses and tags; never post contents or credentials.
//
// Requires RBAC get, create and update on configmaps in that namespace.
type ConfigMapStore struct {
	c      *Client
	prefix string
}

// NewConfigMapStore creates a store; prefix names the ConfigMaps
// (<prefix>-<hash of provider key>).
func NewConfigMapStore(c *Client, prefix string) *ConfigMapStore {
	return &ConfigMapStore{c: c, prefix: prefix}
}

type configMap struct {
	APIVersion string            `json:"apiVersion"`
	Kind       string            `json:"kind"`
	Metadata   objectMeta        `json:"metadata"`
	Data       map[string]string `json:"data"`
}

type objectMeta struct {
	Name            string            `json:"name"`
	Namespace       string            `json:"namespace,omitempty"`
	ResourceVersion string            `json:"resourceVersion,omitempty"`
	Labels          map[string]string `json:"labels,omitempty"`
}

func (s *ConfigMapStore) name(key string) string {
	h := sha256.Sum256([]byte(key))
	return s.prefix + "-" + hex.EncodeToString(h[:])[:12]
}

func (s *ConfigMapStore) path(name string) string {
	p := fmt.Sprintf("/api/v1/namespaces/%s/configmaps", url.PathEscape(s.c.Namespace))
	if name != "" {
		p += "/" + url.PathEscape(name)
	}
	return p
}

// Load implements source.Store.
func (s *ConfigMapStore) Load(ctx context.Context, key string) (*source.Snapshot, error) {
	var cm configMap
	if err := s.c.Do(ctx, http.MethodGet, s.path(s.name(key)), nil, &cm); err != nil {
		if IsStatus(err, http.StatusNotFound) {
			return nil, nil
		}
		return nil, err
	}
	raw, ok := cm.Data[snapshotDataKey]
	if !ok {
		return nil, nil
	}
	var snap source.Snapshot
	if err := json.Unmarshal([]byte(raw), &snap); err != nil {
		return nil, fmt.Errorf("decoding snapshot %s: %w", cm.Metadata.Name, err)
	}
	return &snap, nil
}

// Save implements source.Store. Concurrent writes from other replicas are
// harmless: on a conflict the newer snapshot of the other replica stays.
func (s *ConfigMapStore) Save(ctx context.Context, snap source.Snapshot) error {
	raw, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	name := s.name(snap.Key)
	cm := configMap{
		APIVersion: "v1", Kind: "ConfigMap",
		Metadata: objectMeta{Name: name, Namespace: s.c.Namespace, Labels: map[string]string{
			"app.kubernetes.io/name": "keda-social-scaler", "app.kubernetes.io/component": "schedule-snapshot",
		}},
		Data: map[string]string{snapshotDataKey: string(raw)},
	}
	var cur configMap
	err = s.c.Do(ctx, http.MethodGet, s.path(name), nil, &cur)
	switch {
	case IsStatus(err, http.StatusNotFound):
		err = s.c.Do(ctx, http.MethodPost, s.path(""), cm, nil)
		if IsStatus(err, http.StatusConflict) {
			return nil
		}
		return err
	case err != nil:
		return err
	}
	cm.Metadata.ResourceVersion = cur.Metadata.ResourceVersion
	err = s.c.Do(ctx, http.MethodPut, s.path(name), cm, nil)
	if IsStatus(err, http.StatusConflict) {
		return nil
	}
	return err
}
