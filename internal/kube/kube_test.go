package kube

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gerr1t/keda_social_scaler/internal/core"
	"github.com/gerr1t/keda_social_scaler/internal/source"
)

// fakeAPI is a tiny in-memory API server for ConfigMaps, Events and reads.
type fakeAPI struct {
	mu      sync.Mutex
	objects map[string][]byte // path -> JSON
	rv      int
	posts   []string
}

func newFakeAPI() *fakeAPI { return &fakeAPI{objects: map[string][]byte{}} }

func (f *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	body, _ := io.ReadAll(r.Body)
	switch r.Method {
	case http.MethodGet:
		if b, ok := f.objects[r.URL.Path]; ok {
			_, _ = w.Write(b)
			return
		}
		http.Error(w, `{"reason":"NotFound"}`, http.StatusNotFound)
	case http.MethodPost:
		var obj struct {
			Metadata struct{ Name string } `json:"metadata"`
		}
		_ = json.Unmarshal(body, &obj)
		p := r.URL.Path + "/" + obj.Metadata.Name
		f.posts = append(f.posts, p)
		if _, ok := f.objects[p]; ok {
			http.Error(w, `{"reason":"AlreadyExists"}`, http.StatusConflict)
			return
		}
		f.objects[p] = f.withRV(body)
		w.WriteHeader(http.StatusCreated)
	case http.MethodPut:
		var obj, cur struct {
			Metadata struct{ ResourceVersion string } `json:"metadata"`
		}
		_ = json.Unmarshal(body, &obj)
		_ = json.Unmarshal(f.objects[r.URL.Path], &cur)
		if obj.Metadata.ResourceVersion != cur.Metadata.ResourceVersion {
			http.Error(w, `{"reason":"Conflict"}`, http.StatusConflict)
			return
		}
		f.objects[r.URL.Path] = f.withRV(body)
	}
}

func (f *fakeAPI) withRV(body []byte) []byte {
	f.rv++
	var m map[string]any
	_ = json.Unmarshal(body, &m)
	if md, ok := m["metadata"].(map[string]any); ok {
		md["resourceVersion"] = string(rune('0' + f.rv%10))
	}
	b, _ := json.Marshal(m)
	return b
}

func TestConfigMapStoreRoundTrip(t *testing.T) {
	api := newFakeAPI()
	srv := httptest.NewServer(api)
	defer srv.Close()
	store := NewConfigMapStore(NewForTest(srv.URL, srv.Client(), "keda"), "kss")
	ctx := context.Background()

	if snap, err := store.Load(ctx, "buffer/org1/BUFFER_API_KEY"); snap != nil || err != nil {
		t.Fatalf("empty store: %v %v", snap, err)
	}
	at := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	want := source.Snapshot{Key: "buffer/org1/BUFFER_API_KEY", SavedAt: at, Events: []core.LoadEvent{{ID: "p1", Tags: []string{"load:high"}}}}
	if err := store.Save(ctx, want); err != nil {
		t.Fatal(err)
	}
	want.SavedAt = at.Add(time.Minute)
	if err := store.Save(ctx, want); err != nil { // update path
		t.Fatal(err)
	}
	got, err := store.Load(ctx, want.Key)
	if err != nil || got == nil || !got.SavedAt.Equal(want.SavedAt) || got.Events[0].ID != "p1" {
		t.Fatalf("load: %+v %v", got, err)
	}
	for p := range api.objects {
		if !strings.HasPrefix(p, "/api/v1/namespaces/keda/configmaps/kss-") {
			t.Errorf("unexpected object %s", p)
		}
	}
}

func TestRecorderDeduplicates(t *testing.T) {
	api := newFakeAPI()
	srv := httptest.NewServer(api)
	defer srv.Close()
	rec := NewRecorder(NewForTest(srv.URL, srv.Client(), "keda"))
	ctx, at := context.Background(), time.Now()
	for i := 0; i < 2; i++ { // two replicas see the same transition
		if err := rec.ScaledObjectEvent(ctx, "shop", "web", "Normal", "ScaleWindowOpened", "msg", "opened/high/buffer:p1", at); err != nil {
			t.Fatal(err)
		}
	}
	if err := rec.ScaledObjectEvent(ctx, "shop", "web", "Normal", "ScaleWindowClosed", "msg", "closed/buffer:p1", at); err != nil {
		t.Fatal(err)
	}
	if len(api.objects) != 2 {
		t.Errorf("want 2 distinct events, got %d", len(api.objects))
	}
	for p, b := range api.objects {
		if !strings.HasPrefix(p, "/api/v1/namespaces/shop/events/web.") || !strings.Contains(string(b), `"kind":"ScaledObject"`) {
			t.Errorf("event %s: %s", p, b)
		}
	}
}

func TestObserverKinds(t *testing.T) {
	api := newFakeAPI()
	api.objects["/apis/keda.sh/v1alpha1/namespaces/ns/scaledobjects/dep"] = []byte(`{"spec":{"scaleTargetRef":{"name":"web"}}}`)
	api.objects["/apis/apps/v1/namespaces/ns/deployments/web"] = []byte(`{"spec":{"replicas":5},"status":{"replicas":5,"readyReplicas":3,"availableReplicas":3}}`)
	api.objects["/apis/keda.sh/v1alpha1/namespaces/ns/scaledobjects/sts"] = []byte(`{"spec":{"scaleTargetRef":{"apiVersion":"apps/v1","kind":"StatefulSet","name":"db"}}}`)
	api.objects["/apis/apps/v1/namespaces/ns/statefulsets/db"] = []byte(`{"spec":{"replicas":2},"status":{"replicas":2,"readyReplicas":2}}`)
	api.objects["/apis/keda.sh/v1alpha1/namespaces/ns/scaledobjects/ro"] = []byte(`{"spec":{"scaleTargetRef":{"apiVersion":"argoproj.io/v1alpha1","kind":"Rollout","name":"r"}}}`)
	api.objects["/apis/argoproj.io/v1alpha1/namespaces/ns/rollouts/r/scale"] = []byte(`{"spec":{"replicas":4},"status":{"replicas":3}}`)
	srv := httptest.NewServer(api)
	defer srv.Close()
	o := NewObserver(NewForTest(srv.URL, srv.Client(), "keda"))
	ctx := context.Background()

	cases := map[string]Observation{
		"dep": {Kind: "Deployment", Name: "web", Desired: 5, Current: 5, Ready: 3, Available: 3},
		"sts": {Kind: "StatefulSet", Name: "db", Desired: 2, Current: 2, Ready: 2},
		"ro":  {Kind: "Rollout", Name: "r", Desired: 4, Current: 3},
	}
	for so, want := range cases {
		got, err := o.Observe(ctx, "ns", so)
		if err != nil || got != want {
			t.Errorf("%s: got %+v %v, want %+v", so, got, err, want)
		}
	}
}
