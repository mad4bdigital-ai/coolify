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
	if !ready(client(), []string{"http://127.0.0.1:8080/healthz", "http://127.0.0.1:9090/readyz"}) {
		fmt.Fprintln(os.Stderr, "OAuth gateway or replay store is not ready")
		os.Exit(1)
	}
}
