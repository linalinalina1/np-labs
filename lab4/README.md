# Laboratory Work 4: A Message Broker

Part 1 (HTTP), Tasks 1, 2, and 3. The broker keeps accepted messages in memory and on disk while it is running. Publishing uses configured bearer-token authentication and topic authorization. No gRPC is implemented.

## Architecture

- `Broker` is a .NET 8 console application using `HttpListener`. It accepts HTTP requests concurrently, restores topic state from JSON at startup, and owns the in-memory topic state.
- `Publisher` is a console application using `HttpClient`; it reads lines from standard input and publishes JSON messages.
- `Subscriber` is a console application using `HttpClient` with `ResponseHeadersRead`; it reads newline-delimited JSON from an open HTTP response.
- There are no external packages or messaging frameworks. JSON uses `System.Text.Json`.

The API is:

| Method | Path | Behavior |
| --- | --- | --- |
| `POST` | `/topics/{topic}/messages` | Accepts `{"sender":"teacher","body":"..."}` and returns `202 Accepted` with `id`, `topic`, `sender`, `body`, and UTC `time`. |
| `GET` | `/topics/{topic}/stream` | Keeps an `application/x-ndjson` response open and writes each new message as one flushed JSON line. |
| `GET` | `/topics` | Returns an array of existing topics and accepted-message counts, for example `[ {"topic":"grades","size":2} ]`. |

A stream receives messages published after that subscriber joins; it does not replay earlier messages. A topic first exists when it is published to or subscribed to. Its size counts accepted messages, including messages restored from disk.

## Build and run

From this directory:

```powershell
dotnet build MessageBroker.sln
Copy-Item .\tokens.example.json .\tokens.json
dotnet run --project Broker -- http://localhost:8080/ .\data .\tokens.json
```

The broker defaults to `http://localhost:8080/`. Pass another listener prefix as the first broker argument, or set `BROKER_URL`, for example `http://localhost:9090/`. Use `http://+:8080/` to listen on all host names/interfaces for local-network access. Storage defaults to `data/` relative to the broker's current working directory. Configure it with the optional second argument or `BROKER_STORAGE_DIR`. The required token file is the third argument or `BROKER_TOKENS_FILE`; the default path is `tokens.json`, and startup fails if it is missing or invalid. Stop the broker with Ctrl+C or type `exit` in its console.

In separate terminals, start a subscriber and publisher:

```powershell
dotnet run --project Subscriber -- http://localhost:8080 grades
dotnet run --project Publisher -- http://localhost:8080 grades teacher teacher-token
```

Type a line in the publisher and press Enter. The publisher prints the HTTP status, returned ID, result, and response JSON. The subscriber prints, for example:

```text
[grades] teacher: Lab 3 grades are online
```

List current topics and sizes with:

```powershell
Invoke-RestMethod http://localhost:8080/topics
```

## Two computers on a local network

On the broker computer, allow the HTTP URL prefix and TCP port through Windows. Run the following in an elevated PowerShell window; replace the account if the broker runs under another Windows user:

```powershell
netsh http add urlacl url=http://+:8080/ user="$env:USERDOMAIN\$env:USERNAME"
New-NetFirewallRule -DisplayName "Lab 4 message broker" -Direction Inbound -Protocol TCP -LocalPort 8080 -Action Allow
```

Start the broker listening on all interfaces:

```powershell
dotnet run --project Broker -- http://+:8080/ .\data .\tokens.json
```

Find the broker computer's LAN IPv4 address with `ipconfig`. On both computers, substitute that address in the commands below. Start two subscribers, each in a separate terminal (they may be on either computer):

```powershell
dotnet run --project Subscriber -- http://192.168.1.25:8080 grades
dotnet run --project Subscriber -- http://192.168.1.25:8080 grades
```

Start two publishers in separate terminals, using distinct sender names:

```powershell
dotnet run --project Publisher -- http://192.168.1.25:8080 grades teacher teacher-token
dotnet run --project Publisher -- http://192.168.1.25:8080 grades admin admin-token
```

Replace `192.168.1.25` with the actual broker address. Both subscribers receive each message accepted while they are connected, in the same per-topic order. Windows firewall policy or network isolation may also need to permit inbound TCP port 8080.

## Producer-consumer and synchronization

For each topic, publishers are producers and write `DeliveryBatch` values to an unbounded .NET `Channel`. A single background consumer reads those batches in FIFO order and enqueues each message to the active subscribers captured when that message was accepted. Every subscriber has its own channel and response-writing task. A slow or disconnected response therefore does not hold up the topic consumer or other subscribers. Failed writes remove the subscriber; messages are never retried, which avoids duplicate delivery.

A topic lock protects its next ID, message history, subscriber set, and publication queue insertion. ID assignment, durable persistence, in-memory storage, and enqueueing happen together under that lock, so concurrent publishers cannot create duplicate IDs or reorder accepted messages. IDs start at 1 independently for each topic. A separate lock protects the topic dictionary, and logging is serialized to keep log lines intact. The broker returns `202 Accepted` only after the durable commit succeeds.

Streaming uses one JSON object per line. The subscriber requests headers without waiting for the response to complete, then reads lines incrementally. The broker flushes each written line. Request logs include a UTC timestamp, client, topic, message ID, and result; each successful or failed delivery is logged with the same fields. A dash is used when a field does not apply.

## Part 1 - Task 2: Restarts

### Storage and recovery

The default storage directory is `data/`; select another directory with the broker's second argument or `BROKER_STORAGE_DIR`. Each topic has a separate JSON array in `data/topics/<sha256-topic-name>.json`. A message retains its `id`, `topic`, `sender`, `body`, and UTC `time`. The hash makes topic names safe on Windows filesystems; the topic name remains in every message.

For every publish, the broker prepares the updated topic collection and writes it to a uniquely named temporary file in the same `topics` directory. It flushes the file to disk and closes it, then uses `File.Replace` for an existing history or `File.Move` for a new one. It never truncates the committed file. Only after replacement succeeds does it update in-memory history and enqueue delivery. A failed write returns `503 Service Unavailable` and does not consume an ID or deliver the message.

Before opening the HTTP listener, startup removes leftover `*.tmp` files, then loads and validates every committed `*.json` history. Incomplete temporary files are never read as messages. For each topic the broker restores the full history and highest ID, so the next ID is `highest ID + 1`; `GET /topics` reports the restored count. Corrupt committed JSON causes startup to fail without replacing that file with an empty collection. Subscribers still receive only messages published after they connect.

Storage logs record the directory being loaded, each restored topic and count, successful commits, failed commits, and leftover temporary-file recovery. Startup failures are written to the broker log and standard error.

### Manual demonstration

Run the following from the project directory. Keep the broker's storage path the same across every restart.

1. Build the solution and start the broker in Terminal 1:

```powershell
dotnet build MessageBroker.sln
dotnet run --project Broker -- http://localhost:8080/ .\demo-data .\tokens.json
```

2. In Terminal 2, publish two messages to `grades`:

```powershell
dotnet run --project Publisher -- http://localhost:8080 grades teacher teacher-token
```

Enter `grade one` and `grade two`. Each response should be `HTTP 202 Accepted`, with IDs `1` and `2`.

3. In Terminal 3, publish a message to another topic and inspect counts and stored files:

```powershell
$headers = @{ Authorization = 'Bearer admin-token' }
Invoke-RestMethod -Method Post -Uri http://localhost:8080/topics/news/messages -Headers $headers -ContentType 'application/json' -Body '{"sender":"admin","body":"news one"}'
Invoke-RestMethod http://localhost:8080/topics
Get-ChildItem .\demo-data\topics\*.json | ForEach-Object { Get-Content $_.FullName -Raw | ConvertFrom-Json | Format-Table id,topic,sender,body,time }
```

Capture a screenshot showing the accepted IDs, topic counts (`grades: 2`, `news: 1`), and the JSON files.

4. Stop the broker normally by typing `exit` in Terminal 1. Start it again with the same address and storage directory:

```powershell
dotnet run --project Broker -- http://localhost:8080/ .\demo-data .\tokens.json
```

`GET /topics` should still show `grades: 2` and `news: 1`. Publish another `grades` message; its ID should be `3`. Publish to `news`; its ID should be `2`. Capture a screenshot showing restored counts and continued IDs.

5. Demonstrate forced process termination after an acknowledged message. Publish one more `grades` line and note its `202` response. In another PowerShell terminal, identify the broker process and terminate that process forcefully:

```powershell
Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -match 'Broker(\.dll|\.exe)' } | Select-Object ProcessId,CommandLine
Stop-Process -Id <broker-process-id> -Force
```

Restart the broker with the same command and storage path. The acknowledged message must still be in `grades` history, and the next publication must receive the following ID. Capture a screenshot of the persisted JSON and the next accepted ID. This is a forced termination after a completed commit; it is not a claim that the process was killed during an active write.

### Integration tests

Run all three scripts after building:

```powershell
dotnet build MessageBroker.sln
./tests/Integration.Tests.ps1
./tests/Restarts.Tests.ps1
./tests/Strangers.Tests.ps1
```

The Task 1 suite uses an isolated temporary storage directory. The Task 2 suite checks persistence, normal restart, restored topic sizes, independent continued IDs, offline publishing, forced termination after acknowledgement, concurrent commits, and failed persistence. It simulates an interrupted write by placing an incomplete temporary file beside a valid committed file, then verifies startup removes the temp file and leaves the committed bytes unchanged. This simulation is distinct from the actual forced-process-termination test; the suite does not kill the broker during a live file write.

Expected outputs:

```text
PASS: 12 integration checks
PASS: 12 restart checks
PASS: 22 strangers checks
```

## Task 1 tests
The Task 1 script launches a broker on a temporary local port and two actual subscriber processes. It verifies a basic publish/stream exchange, simultaneous publisher requests and contiguous unique IDs, matching order at two subscribers, topic isolation, independent topic IDs, publishing without subscribers, subscriber disconnect behavior, prompt accepted responses, topic sizes, malformed requests, and broker request/delivery logs. It cleans up its processes and temporary output on completion. Run it with `./tests/Integration.Tests.ps1` as shown above.

## Part 1 - Task 3: Strangers

### Authentication and authorization

Authentication proves which configured publisher is making a request: every `POST /topics/{topic}/messages` request must include `Authorization: Bearer <token>`. Authorization then checks whether that publisher's configured topic list includes the requested topic. The `sender` in the unchanged JSON message must exactly match the authenticated publisher name; otherwise the request is rejected with `403 Forbidden`.

The broker reads a JSON array at startup. Each entry contains a unique token, publisher name, and one or more authorized topic names. `tokens.example.json` contains demonstration credentials. Copy it to the ignored local file `tokens.json`, then provide that path as the third broker argument or through `BROKER_TOKENS_FILE`. A missing, malformed, duplicate-token, or otherwise invalid configuration stops startup; authentication is never silently disabled.

```json
[
	{ "token": "teacher-token", "name": "teacher", "topics": ["grades"] },
	{ "token": "ana-token", "name": "Ana", "topics": ["news"] },
	{ "token": "admin-token", "name": "admin", "topics": ["grades", "news"] }
]
```

`202 Accepted` means the authorized message was persisted and queued for delivery. `401 Unauthorized` means the Bearer credentials are missing or invalid; each such response includes `WWW-Authenticate: Bearer`. `403 Forbidden` means the token is valid but the publisher is not allowed on that topic, or the request attempts to impersonate another sender. Rejected publications do not create topics, consume IDs, update storage, or reach subscribers. `GET /topics` and `GET /topics/{topic}/stream` remain public.

### Manual demonstration

Use separate terminals from the `lab4` directory. First create the local credential file and start the broker with isolated demo storage:

```powershell
Copy-Item .\tokens.example.json .\tokens.json
dotnet run --project Broker -- http://localhost:8080/ .\strangers-demo-data .\tokens.json
```

Start a subscriber in another terminal, then publish as the authorized teacher:

```powershell
dotnet run --project Subscriber -- http://localhost:8080 grades
dotnet run --project Publisher -- http://localhost:8080 grades teacher teacher-token
```

Type `grade one` in the Publisher. Capture the `HTTP 202 Accepted` result, returned ID, and the subscriber's matching message. Run a second Publisher using `ana-token` on `news`, and an admin Publisher on each topic:

```powershell
dotnet run --project Publisher -- http://localhost:8080 news Ana ana-token
dotnet run --project Publisher -- http://localhost:8080 grades admin admin-token
dotnet run --project Publisher -- http://localhost:8080 news admin admin-token
```

Demonstrate authorization failure by trying the teacher's valid token on `news`. The sender must still match the token identity, so use `teacher`:

```powershell
dotnet run --project Publisher -- http://localhost:8080 news teacher teacher-token
```

The Publisher remains interactive and displays `HTTP 403 Forbidden`. To inspect public topic counts and directly inspect the required challenge header for a request with no token, run:

```powershell
Invoke-RestMethod http://localhost:8080/topics
$client = [System.Net.Http.HttpClient]::new()
$content = [System.Net.Http.StringContent]::new('{"sender":"teacher","body":"missing credential"}', [Text.Encoding]::UTF8, 'application/json')
$response = $client.PostAsync('http://localhost:8080/topics/grades/messages', $content).GetAwaiter().GetResult()
$response.StatusCode
$response.Headers.WwwAuthenticate
$response.Content.ReadAsStringAsync().GetAwaiter().GetResult()
$response.Dispose(); $content.Dispose(); $client.Dispose()
```

The response should show `Unauthorized` and `Bearer`. Capture screenshots of the broker startup/configuration, subscriber and accepted publication, the `403` Publisher result, and the `401` status with its `WWW-Authenticate` header. These show successful authentication, topic authorization, and rejection without exposing any token in broker logs.

Run the complete verification from PowerShell:

```powershell
dotnet build MessageBroker.sln
./tests/Integration.Tests.ps1
./tests/Restarts.Tests.ps1
./tests/Strangers.Tests.ps1
```

The scripts create isolated temporary storage and token configurations and remove them when finished. Demonstration tokens and plain HTTP are for this laboratory only; they are not production security. Use TLS and an appropriately managed credential system for a real deployment.