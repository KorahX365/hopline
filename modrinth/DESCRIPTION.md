# StageHop

![StageHop Banner](https://raw.githubusercontent.com/KorahX365/hopline/main/modrinth/readme-31x9.png)

**StageHop** is a specialized networking library fork of **Hopline** designed for **SwapCraft** and **StageCraft**, enabling seamless P2P world-hosting handoffs and live stage UDP tunneling without port forwarding.

---

## Key Features

### 1. P2P Host Prewarming & Session Reuse (`SwapCraft`)
- Prewarms a P2P host session (`HoplineClient.prewarmHost(...)`) **before** leaving the current world, returning a valid `hop1:...` invite code without any external Worker or signaling server.
- Adopts the prewarmed session (`HoplineClient.adoptPrewarmedHost(...)` or `HoplineClient.invite(...)`) once the new `IntegratedServer` opens to LAN, preserving the same `P2pHost`, UDP socket, relay selection, and `hop1:...` invite code.
- Safely handles guests connecting during the prewarm-to-LAN transition window.

### 2. Optional P2P UDP Tunnels (`StageCraft`)
- Opt-in registry (`dev.hopline.api.udp.HoplineUdpTunnels`) disabled by default so standard Minecraft sessions remain untouched.
- **Art-Net (UDP `6454`, Channel `2`):** Bidirectional DMX + `ArtPoll`/`ArtPollReply` discovery over P2P.
- **Resolume / Video (UDP `6455`, Channel `3`):** Unreliable fragmented `GUEST_TO_HOST` tunnel (`≤ 1200 B` chunks) for live `TMRWJPG`/`TMRWVID` frames, dropping incomplete frames instead of stalling.
- **Congestion Isolation:** UDP tunnel traffic uses a dedicated relay queue isolated from Minecraft's TCP `RelayBackpressure` (drop-oldest on congestion).
- **Host Migration Survival:** Guest-side loopback sockets (`127.0.0.1:6454/6455`) remain bound across `leaveWorld` and SwapCraft host migrations.

---

## Credits & MIT License

StageHop is a derivative fork of **[Hopline](https://github.com/Gnevoo/hopline)** by **Gnevoo**, used and redistributed under the **MIT License**.

All original Hopline code, wire protocol compatibility (`WireCompat`), and notices are preserved in [`LICENSE`](https://github.com/KorahX365/hopline/blob/main/LICENSE) and [`THIRD_PARTY_NOTICES.md`](https://github.com/KorahX365/hopline/blob/main/THIRD_PARTY_NOTICES.md).

```text
MIT License

Copyright (c) 2026 Gnevoo (Original Hopline)
Copyright (c) 2026 KorahX365 (StageHop fork)

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.
```
