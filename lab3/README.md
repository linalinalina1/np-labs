# Lab 3 bonus — C# ↔ Python UDP LAN chat

This package includes the **original C# .NET 8 chat** and a separate **Python 3.10+ peer** implementing the same `LanChat-v1` protocol. The Python version uses direct UDP sockets (`socket`), not a chat framework. No server is required.

## Build and run

Terminal 1 (C# peer, from `CSharpPeer`):

```powershell
dotnet build -c Release
dotnet run -c Release -- Ana 50000 "shared-lab-passphrase"
```

Terminal 2 (Python peer, from `PythonPeer`):

```powershell
python -m pip install -r requirements.txt
python chat.py Ion 50000 "shared-lab-passphrase"
```

Optionally use a third peer and a second LAN computer. Allow inbound UDP through local firewalls. Multicast to `239.255.42.99:50000` must be permitted by the LAN/router/hotspot. Use a **non-reused** passphrase (command-line arguments may be visible to other local users).

Use plain messages for general chat, `/msg Ion hello` for private messages, `/users` to list peers, and `/quit` to announce leaving. Each peer writes timestamped UDP logs to its own `logs/` directory.

## Shared wire protocol

- UTF-8 JSON, `snake_case` field names, one UDP datagram per message; `v:1`.
- Common packet fields: `v`, `kind`, `id` (lowercase 32-character hex), `name`, `private_port`, `mid` (32-character hex).
- Kinds: `join`, `hello`, `heartbeat`, `leave`, `general`, `private`, `conflict`.
- `general`: add `text` (1–500 Unicode characters).
- `private`: add `to` (receiver ID), `nonce` (base64, 12 bytes), `cipher` (base64 of ciphertext concatenated with 16-byte authentication tag).
- Shared key: PBKDF2-HMAC-SHA256(passphrase UTF-8, salt UTF-8 `LanChat-v1-port-{port}`, 210000 iterations, 32 bytes).
- Encryption: AES-256-GCM with a random 12-byte nonce for every private message. Associated data is UTF-8 `senderId|receiverId|messageId`.
- Multicast address `239.255.42.99`, TTL 1. General messages and presence announcements share the configured multicast port. Each process binds a separate ephemeral UDP port for encrypted private messages and unicast discovery replies.
- Presence heartbeat every 5 seconds; timeout after 15 seconds.

## Bonus demonstration checklist

1. Run the C# peer as Ana and the Python peer as Ion with the same port and passphrase.
2. Run `/users` in both; capture screenshots showing the other peer with its UDP endpoint.
3. Send one general message from each language and capture both console windows.
4. Send `/msg Ion hello` from C#; verify only Python receives it. Send `/msg Ana reply` from Python; verify only C# receives it.
5. Capture the general/private message logs and optionally a packet capture to show the encrypted private payload.
6. Add these screenshots to the report's two bonus figure placeholders and report only observations actually obtained.

## Validation status

Python compatibility tests in `PythonPeer/test_protocol.py` pass for key derivation, AES-GCM packet construction and authenticated-data tampering. A full C#↔Python integration test was **not executed** in the creation environment (the .NET SDK was unavailable); confirm on your machine. The original C# application is included without modification.
