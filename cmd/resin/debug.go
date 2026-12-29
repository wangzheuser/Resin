package main

import (
	"encoding/json"
	"net/http"
	"net/http/pprof"
	"runtime"

	"github.com/Resinat/Resin/internal/netutil"
)

func newDebugMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	mux.Handle("/debug/pprof/allocs", pprof.Handler("allocs"))
	mux.Handle("/debug/pprof/block", pprof.Handler("block"))
	mux.Handle("/debug/pprof/goroutine", pprof.Handler("goroutine"))
	mux.Handle("/debug/pprof/heap", pprof.Handler("heap"))
	mux.Handle("/debug/pprof/mutex", pprof.Handler("mutex"))
	mux.Handle("/debug/pprof/threadcreate", pprof.Handler("threadcreate"))
	mux.HandleFunc("/debug/runtime", func(w http.ResponseWriter, _ *http.Request) {
		var mem runtime.MemStats
		runtime.ReadMemStats(&mem)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(struct {
			Alloc      uint64                `json:"alloc_bytes"`
			HeapAlloc  uint64                `json:"heap_alloc_bytes"`
			HeapInuse  uint64                `json:"heap_inuse_bytes"`
			HeapSys    uint64                `json:"heap_sys_bytes"`
			NumGC      uint32                `json:"num_gc"`
			Goroutines int                   `json:"goroutines"`
			GOMAXPROCS int                   `json:"gomaxprocs"`
			DialGate   netutil.DialGateStats `json:"dial_gate"`
		}{mem.Alloc, mem.HeapAlloc, mem.HeapInuse, mem.HeapSys, mem.NumGC, runtime.NumGoroutine(), runtime.GOMAXPROCS(0), netutil.DefaultDialGateSnapshot()})
	})
	return mux
}
