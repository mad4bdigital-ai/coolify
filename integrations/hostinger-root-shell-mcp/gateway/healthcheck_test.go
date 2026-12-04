package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestReadinessRequiresBothEndpoints(t *testing.T) {
	for _, tc := range []struct {
		name string
		status int
		want bool
	}{
		{"healthy", 200, true},
		{"redis-unavailable", 503, false},
		{"bad-gateway", 502, false},
		{"redirect", 302, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/healthz" {
					w.WriteHeader(200)
				} else if tc.status == 302 {
					http.Redirect(w, r, "/healthz", 302)
				} else {
					w.WriteHeader(tc.status)
				}
			}))
			defer server.Close()
			if got := ready(client(), []string{server.URL+"/healthz", server.URL+"/readyz"}); got != tc.want {
				t.Fatalf("ready = %t; want %t", got, tc.want)
			}
		})
	}
}

func TestUnreachableGateway(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
	}))
	endpoint := server.URL + "/healthz"
	server.Close()
	if ready(client(), []string{endpoint}) {
		t.Fatal("closed listener must not be ready")
	}
}
