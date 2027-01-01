package egressintel

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net/netip"
	"os"
	"path/filepath"
	"time"

	"github.com/Resinat/Resin/internal/node"
	"github.com/Resinat/Resin/internal/platform"
	"github.com/Resinat/Resin/internal/topology"
)

const hintsFile = "verification-hints.json"

func hintKey(h node.Hash, ip netip.Addr) string {
	digest := sha256.Sum256(append(h[:], ip.AsSlice()...))
	return hex.EncodeToString(digest[:])
}

func readVerificationHints(dir string) map[string]int64 {
	f, err := os.Open(filepath.Join(dir, hintsFile))
	if err != nil {
		return nil
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 64<<10))
	var hints map[string]int64
	if err != nil || json.Unmarshal(data, &hints) != nil {
		return nil
	}
	return hints
}

// On a clean stop, save only recent successes. A missing cache costs a cold scan.
func saveVerificationHints(dir string, pool *topology.GlobalNodePool) {
	now := time.Now()
	hints := make(map[string]int64)
	pool.Range(func(h node.Hash, e *node.NodeEntry) bool {
		ip := e.GetEgressIP()
		if e.IsHealthy() && platform.VerifiedEgress(e, ip, now) {
			hints[hintKey(h, ip)] = e.EgressVerification().CheckedAt.UnixNano()
		}
		return len(hints) < verificationBatch*int(platform.EgressVerificationTTL/scanInterval)
	})
	if len(hints) == 0 {
		return
	}
	if err := writeHints(dir, hints); err != nil {
		log.Print("egress verification: could not save cold start hints")
	}
}

func writeHints(dir string, hints map[string]int64) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, "verify-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	err = json.NewEncoder(f).Encode(hints)
	if closeErr := f.Close(); err != nil {
		return err
	} else if closeErr != nil {
		return closeErr
	}
	return os.Rename(f.Name(), filepath.Join(dir, hintsFile))
}
