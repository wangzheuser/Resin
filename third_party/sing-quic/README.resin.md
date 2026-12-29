# sing-quic dependency

This directory contains `github.com/sagernet/sing-quic v0.5.3` from the Go
module cache. The root `go.mod` replaces the module with this local copy so
Resin can make Hysteria, Hysteria2 and TUIC connection setup honor the
per-dial context supplied by `DialWithSetup`.

The upstream clients stored their build context on the client and used it for
the UDP socket dial and initial QUIC handshake. That ignored request
cancellation while holding `connAccess`, so a timed-out probe could retain a
physical dial permit indefinitely. The local patch uses the `offerNew(ctx)`
argument for those setup operations while retaining the build context for the
established connection's long-lived clock and packet handling.
