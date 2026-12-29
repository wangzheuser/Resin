package main

import (
	"encoding/json"
	"net/http/httptest"
	"testing"
)

func TestDebugRuntimeEndpoint(t *testing.T) {
	response := httptest.NewRecorder()
	newDebugMux().ServeHTTP(response, httptest.NewRequest("GET", "/debug/runtime", nil))
	if response.Code != 200 {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	var got map[string]any
	if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"alloc_bytes", "heap_alloc_bytes", "heap_inuse_bytes", "heap_sys_bytes", "num_gc", "goroutines", "gomaxprocs", "dial_gate"} {
		if _, ok := got[key]; !ok {
			t.Errorf("missing %q in %#v", key, got)
		}
	}
}

func TestDebugPprofEndpoint(t *testing.T) {
	response := httptest.NewRecorder()
	newDebugMux().ServeHTTP(response, httptest.NewRequest("GET", "/debug/pprof/", nil))
	if response.Code != 200 {
		t.Fatalf("status=%d", response.Code)
	}
}
