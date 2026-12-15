/*
Copyright 2026.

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

package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
	"github.com/Ningendo7/kubernetes-upgrade-operator/pkg/provider"
)

// TestRequestTimeout_RetryDialsAgain: a request that hangs is cut off at
// the limit, and the next request opens a new connection rather than
// queueing behind the stuck one. That is what lets a lease renewal reach a
// different API server when one stops answering. Each cut-off request is
// logged, because client-go recovers from it without logging anything at
// the default verbosity.
func TestRequestTimeout_RetryDialsAgain(t *testing.T) {
	var hang atomic.Bool
	hang.Store(true)
	release := make(chan struct{})
	defer close(release)
	var dials atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hang.Load() {
			select {
			case <-release:
			case <-r.Context().Done():
			}
			return
		}
		_, _ = io.WriteString(w, "ok")
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			dials.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	var mu sync.Mutex
	var logged []string
	log := funcr.New(func(prefix, args string) {
		mu.Lock()
		defer mu.Unlock()
		logged = append(logged, args)
	}, funcr.Options{})
	logLines := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), logged...)
	}

	client := &http.Client{Transport: requestTimeout{next: &http.Transport{}, timeout: 200 * time.Millisecond, log: log}}

	get := func() (string, error) {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, srv.URL, nil)
		if err != nil {
			return "", err
		}
		resp, err := client.Do(req)
		if err != nil {
			return "", err
		}
		defer func() { _ = resp.Body.Close() }()
		body, err := io.ReadAll(resp.Body)
		return string(body), err
	}

	start := time.Now()
	if _, err := get(); err == nil {
		t.Fatal("expected the hung request to fail")
	}
	if waited := time.Since(start); waited > 2*time.Second {
		t.Fatalf("hung request took %s, want about the 200ms limit", waited)
	}
	if lines := logLines(); len(lines) != 1 || !strings.Contains(lines[0], "Leader election request timed out") {
		t.Fatalf("log after the hung request = %q, want one timeout line", lines)
	}

	hang.Store(false)
	body, err := get()
	if err != nil || body != "ok" {
		t.Fatalf("retry body = %q, err %v; the deadline must not cut off a body still being read", body, err)
	}
	if n := dials.Load(); n != 2 {
		t.Errorf("connections opened = %d, want 2: the retry must not reuse the stuck connection", n)
	}
	if lines := logLines(); len(lines) != 1 {
		t.Errorf("log after the retry = %q, want only the earlier timeout line", lines)
	}
}

// TestWaitForAPIServer: startup waits while the API server is down and goes
// on as soon as it answers, and never waits past its limit.
func TestWaitForAPIServer(t *testing.T) {
	var calls atomic.Int32
	waitForAPIServer(func() error {
		if calls.Add(1) < 3 {
			return errors.New("connection refused")
		}
		return nil
	}, time.Second, 10*time.Millisecond)
	if n := calls.Load(); n != 3 {
		t.Errorf("pinged %d times, want 3: it must stop as soon as the API server answers", n)
	}

	start := time.Now()
	waitForAPIServer(func() error { return errors.New("connection refused") }, 100*time.Millisecond, 10*time.Millisecond)
	if waited := time.Since(start); waited > time.Second {
		t.Errorf("waited %s for an API server that never answered, want about the 100ms limit", waited)
	}
}

// TestSetMemoryLimit: the runtime's soft limit is 90% of the container's,
// and an explicit GOMEMLIMIT or an unreadable limit leaves it alone.
func TestSetMemoryLimit(t *testing.T) {
	original := debug.SetMemoryLimit(-1)
	t.Cleanup(func() { debug.SetMemoryLimit(original) })

	cases := []struct {
		name           string
		container, env string
		want           int64
	}{
		{"container limit", "134217728", "", 134217728 / 10 * 9},
		{"GOMEMLIMIT set", "134217728", "100MiB", original},
		{"no limit", "", "", original},
		{"unreadable limit", "128Mi", "", original},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			debug.SetMemoryLimit(original)
			setMemoryLimit(tc.container, tc.env)
			if got := debug.SetMemoryLimit(-1); got != tc.want {
				t.Errorf("memory limit = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestManagerRegistersOnlyProvidersItCanUpgrade: discovery refuses a group
// whose provider has no adapter, before any node is touched. A placeholder
// adapter registered here would instead let such a group be drained and
// then wait forever.
func TestManagerRegistersOnlyProvidersItCanUpgrade(t *testing.T) {
	for _, p := range []upgradev1alpha1.ProviderType{
		upgradev1alpha1.ProviderKubeadm, upgradev1alpha1.ProviderGeneric,
	} {
		if _, ok := provider.DefaultRegistry.Get(p); !ok {
			t.Errorf("%s is not registered", p)
		}
	}
	for _, p := range []upgradev1alpha1.ProviderType{
		upgradev1alpha1.ProviderAWSEKSManagedNodeGroup,
		upgradev1alpha1.ProviderAWSAutoScalingGroup,
		upgradev1alpha1.ProviderLinodeLKE,
	} {
		if _, ok := provider.DefaultRegistry.Get(p); ok {
			t.Errorf("%s is registered, but its adapter is a placeholder", p)
		}
	}
}
