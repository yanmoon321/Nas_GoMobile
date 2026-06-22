# Nas_GoMobile

windows 编译 gomobile bind -target=android -androidapi 28 -ldflags="-checklinkname=0" -o ../whisper_client_new/android/app/libs/nasapp.aar .


mac 编译  gomobile bind -target=ios -o /Users/dh/Documents/workplace/wxb/ios/whisper_client_new/ios/nasapp.xcframework .

## Android P2P notes

- `github.com/multiformats/go-multiaddr` 已在 `third_party/go-multiaddr` 本地 fork，并通过 `go.mod replace` 替换。
- 这个 fork 只改了一处 Android 地址枚举逻辑：`go-multiaddr/net` 在 Android 上改用 `anet.InterfaceAddrs()`，避开 `netlinkrib: permission denied`。
- 上游 `go-libp2p` 没有被整体 fork；后续如果要跟进上游，优先维护 `third_party/go-multiaddr` 这一个小 fork。
- 当前项目的打洞补强在 `node.go`：
  - Android 本机 LAN IP 选择增加了接口优先级，避免优先选到桥接/虚拟网卡地址。
  - relay 预热成功后，会额外从 peerstore 中提取非 `p2p-circuit` 地址，再主动尝试一次直连。
- 如果日志里仍然长期只有 `relay`：
  - 先看 `HeartbeatSnapshot` 里的 `targetAddrs` 是否存在非 relay 公网地址。
  - 再看是否出现 `目标直连候选`、`目标主动直连失败`、`holepunch_start`、`direct_dial` 这些日志。
  - 如果 `targetAddrs` 里只有 relay 地址，说明远端自己就没有向外暴露可用直连候选，单靠本端改动也打不起来。
