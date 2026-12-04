// Package main implements a fixed, local OAuth gateway readiness probe.
package main

import (
	"fmt"
	"net/http"
	"os"
	"time"
)

func client() *http.Client {
	return &http.Client{
		Timeout: 1500 * time.Millisecond,
		Transport: &http.Transport{Proxy: nil},
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func ready(c *http.Client, endpoints []string) bool {
	for _, endpoint := range endpoints {
		response, err := c.Get(endpoint)
		if err != nil {
			return false
		}
		response.Body.Close()
		if response.StatusCode != http.StatusOK {
			return false
		}
	}
	return true
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "--report" {
		if err := printEvidence(evidenceDir); err != nil {
			fmt.Fprintln(os.Stderr, "Gateway evidence unavailable")
			os.Exit(1)
		}
		return
	}
	ok := ready(client(), []string{"http://127.0.0.1:8080/healthz", "http://127.0.0.1:9090/readyz"})
	// Preserve the existing readiness verdict; the extra probe is bounded.
	if os.Getenv("REGISTRY_GATEWAY_EVIDENCE") == "1" {
		c := client()
		c.Timeout = 400 * time.Millisecond
		if err := saveObservation(evidenceDir, collectEvidence(c, ok)); err != nil {
			fmt.Fprintln(os.Stderr, "Gateway evidence unavailable")
		}
	}
	if !ok {
		fmt.Fprintln(os.Stderr, "OAuth gateway or replay store is not ready")
		os.Exit(1)
	}
}
