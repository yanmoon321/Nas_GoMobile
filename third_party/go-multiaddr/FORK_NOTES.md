# Fork Notes

This directory is a local fork of `github.com/multiformats/go-multiaddr`.

## Why this fork exists

`go-libp2p` calls `go-multiaddr/net.InterfaceMultiaddrs()`, which normally uses
`net.InterfaceAddrs()`.

On Android 11+ with gomobile, `net.InterfaceAddrs()` may fail with:

`route ip+net: netlinkrib: permission denied`

This breaks libp2p address resolution paths such as:

- `swarm.InterfaceListenAddresses()`
- identify observed-address handling

The app already uses `github.com/wlynxg/anet` in its own code, but that does
not automatically replace `net.InterfaceAddrs()` inside third-party libraries.

Because of that, this fork patches `go-multiaddr` directly.

## What was changed

Only the Android interface-address lookup path was changed.

Files added:

- `net/interface_addrs_android.go`
- `net/interface_addrs_default.go`

File changed:

- `net/net.go`

Behavior:

- On Android, `InterfaceMultiaddrs()` now uses `anet.InterfaceAddrs()`
- On non-Android platforms, behavior stays the same and still uses the Go
  standard library

This is intended to be the smallest possible patch.

## How this fork is used

The parent module uses a local replace in:

- `D:/flutterworkspace/Nas_GoMobile/go.mod`

Current wiring:

```go
replace github.com/multiformats/go-multiaddr => ./third_party/go-multiaddr
```

As long as that `replace` remains, builds will use this local fork and upstream
releases will not automatically overwrite it.

## Important maintenance rule

Upstream changes are not applied automatically.

If `go-libp2p` or `go-multiaddr` is upgraded later, check whether upstream
changed any of these areas:

- `net/net.go`
- `net/resolve.go`
- `net` package Android/network-interface logic

If upstream changes those files, re-review this patch before upgrading.

## Android build note

`anet` requires the linker flag below on newer Go versions:

```text
-checklinkname=0
```

For gomobile in this project, keep the equivalent `ldflags` setting when
building Android artifacts.

## When this fork can be removed

This fork can likely be removed if one of these becomes true:

1. upstream `go-multiaddr` adds an Android-safe implementation
2. upstream Go/gomobile fully fixes the Android `net.InterfaceAddrs()` path
3. libp2p stops depending on this path for Android listen-address resolution

Until then, treat this fork as an Android compatibility patch.
