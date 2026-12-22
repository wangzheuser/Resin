//go:build with_wireguard && with_gvisor

package outbound

import (
	"io"
	"sync"
	"testing"

	"github.com/sagernet/sing/service"
	"github.com/sagernet/sing/service/pause"
)

func TestWireGuardParallelBuildAndImmediateClose(t *testing.T) {
	b := newTestSingboxBuilder(t)
	defer b.Close()
	original := service.FromContext[pause.Manager](b.ctx)
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 8 {
				ob, err := b.Build(wireGuardLoopbackOptions)
				if err != nil {
					t.Errorf("build: %v", err)
					return
				}
				closer, ok := ob.(io.Closer)
				if !ok {
					t.Error("wireguard outbound has no Close")
					return
				}
				if err := closer.Close(); err != nil {
					t.Errorf("close: %v", err)
					return
				}
			}
		})
	}
	wg.Wait()
	if service.FromContext[pause.Manager](b.ctx) != original {
		t.Fatal("device lifecycle leaked into the shared builder")
	}
}
