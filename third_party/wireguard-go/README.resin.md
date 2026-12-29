# WireGuard dependency

This directory contains the build sources and license from
`github.com/sagernet/wireguard-go v0.0.1-beta.7`. The root `go.mod` pins this
local module so the shutdown fix applies to each build.

The downstream change is in `device/device.go`. `Close` acquires the device
state lock before the IPC lock, matching `Up`, and drains bind and peer workers
before closing the TUN. Closing the gVisor TUN detaches the network dispatcher
that the receive workers use.

The fork also reduces `conn.IdealBatchSize` from 128 to 16. Resin caches many
short-lived WireGuard outbounds, and the original batch size retains roughly
24 MiB of packet buffers per dual-stack device. The smaller batch preserves
UDP batching while bounding that per-device cost; `SingboxBuilder` defaults
unspecified WireGuard workers to two and honors an explicit node setting.

Before replacing this module, run the WireGuard shutdown regression with
`go test -tags 'with_wireguard with_gvisor' ./internal/outbound -run TestWireGuardCloseDrainsInboundBeforeClosingTUN`.
