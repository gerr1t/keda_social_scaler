package kube

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

// Recorder writes Kubernetes Events on ScaledObjects, so scaling windows show
// up in `kubectl describe scaledobject` and `kubectl get events`.
//
// Event names are derived from their content, so when several scaler
// replicas record the same transition, only the first one is stored.
// Requires RBAC create on events.
type Recorder struct {
	c *Client
}

// NewRecorder creates a recorder.
func NewRecorder(c *Client) *Recorder { return &Recorder{c: c} }

type event struct {
	APIVersion          string          `json:"apiVersion"`
	Kind                string          `json:"kind"`
	Metadata            objectMeta      `json:"metadata"`
	InvolvedObject      objectReference `json:"involvedObject"`
	Reason              string          `json:"reason"`
	Message             string          `json:"message"`
	Type                string          `json:"type"`
	FirstTimestamp      time.Time       `json:"firstTimestamp"`
	LastTimestamp       time.Time       `json:"lastTimestamp"`
	Count               int             `json:"count"`
	Source              eventSource     `json:"source"`
	ReportingController string          `json:"reportingComponent"`
}

type objectReference struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Namespace  string `json:"namespace"`
	Name       string `json:"name"`
}

type eventSource struct {
	Component string `json:"component"`
}

// ScaledObjectEvent records a Normal (or Warning) event on a ScaledObject.
// dedupKey identifies the transition; events with the same ScaledObject,
// reason and dedupKey are stored once.
func (r *Recorder) ScaledObjectEvent(ctx context.Context, namespace, name, eventType, reason, message, dedupKey string, at time.Time) error {
	h := sha256.Sum256([]byte(reason + "/" + dedupKey))
	evName := fmt.Sprintf("%s.%s", name, hex.EncodeToString(h[:])[:16])
	if len(evName) > 253 {
		evName = evName[len(evName)-253:]
	}
	ev := event{
		APIVersion: "v1", Kind: "Event",
		Metadata: objectMeta{Name: evName, Namespace: namespace},
		InvolvedObject: objectReference{
			APIVersion: "keda.sh/v1alpha1", Kind: "ScaledObject", Namespace: namespace, Name: name,
		},
		Reason: reason, Message: message, Type: eventType,
		FirstTimestamp: at.UTC(), LastTimestamp: at.UTC(), Count: 1,
		Source:              eventSource{Component: "keda-social-scaler"},
		ReportingController: "keda-social-scaler",
	}
	err := r.c.Do(ctx, http.MethodPost, fmt.Sprintf("/api/v1/namespaces/%s/events", url.PathEscape(namespace)), ev, nil)
	if IsStatus(err, http.StatusConflict) {
		return nil
	}
	return err
}
