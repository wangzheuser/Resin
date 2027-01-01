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

// Positive timestamps prioritize a fresh verification. Negative ones demote
// recently failed pairs across restarts. Neither grants access to a route.
func (s *Service) saveVerificationHints(dir string, now time.Time) {
	cutoff := now.Add(-platform.EgressVerificationTTL).UnixNano()
	for key, stamp := range s.hints {
		if stamp < 0 {
			stamp = -stamp
		}
		if len(key) != sha256.Size*2 || stamp <= cutoff || stamp > now.UnixNano() {
			delete(s.hints, key)
		}
	}
	// Keep the JSON within the 64 KiB reader budget even after rapid restarts.
	for len(s.hints) > 640 {
		var oldest string
		var minStamp int64
		for key, stamp := range s.hints {
			if stamp < 0 {
				stamp = -stamp
			}
			if oldest == "" || stamp < minStamp {
				oldest, minStamp = key, stamp
			}
		}
		delete(s.hints, oldest)
	}
	if err := writeHints(dir, s.hints); err != nil {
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
