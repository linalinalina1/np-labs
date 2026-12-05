# Laboratory Work 4: A Message Broker

Part 1 (HTTP), Tasks 1, 2, and 3, and Part 2 (gRPC), Tasks 1, 2, and 3. The HTTP and gRPC brokers are independently runnable. The gRPC broker supports persistent histories, restart recovery, and publisher authentication through gRPC metadata.

## Architecture

- `Broker` is a .NET 8 console application using `HttpListener`. It accepts HTTP requests concurrently, restores topic state from JSON at startup, and owns the in-memory topic state.
- `Publisher` is a console application using `HttpClient`; it reads lines from standard input and publishes JSON messages.
- `Subscriber` is a console application using `HttpClient` with `ResponseHeadersRead`; it reads newline-delimited JSON from an open HTTP response.
- There are no external packages or messaging frameworks. JSON uses `System.Text.Json`.
- `Grpc/Broker`, `Grpc/Publisher`, and `Grpc/Subscriber` are separate .NET 8 applications. They use gRPC over HTTP/2 and the shared `Grpc/Contracts/broker.proto` contract.
- `Grpc/IntegrationTests` is a generated-client integration helper used by `tests/Grpc.Integration.Tests.ps1`.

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

## Part 2 - gRPC, Task 1: Publish and deliver

### Projects and contract

The gRPC implementation is independent of the HTTP implementation and uses its own port (5000 by default):

```text
Grpc/
	Broker/             ASP.NET Core gRPC server (assembly: GrpcBroker)
	Publisher/          Generated-client console publisher (assembly: GrpcPublisher)
	Subscriber/         Generated-client console subscriber (assembly: GrpcSubscriber)
	Contracts/
		broker.proto      The single shared Protocol Buffers contract
	IntegrationTests/   Generated-client test and ListTopics helper
```

Protocol Buffers describes the service and its strongly typed request and response messages in a language-neutral schema. The one `broker.proto` declares `Publish`, server-streaming `Subscribe`, and `ListTopics`, along with the required message fields and a protobuf `Timestamp`. Each application project links that file and uses `Grpc.Tools` at build time to generate client or server C# code; generated classes are not hand-written. The server uses `Grpc.AspNetCore`; clients use `Grpc.Net.Client`; the contract uses `Google.Protobuf`.

`Publish` and `ListTopics` are unary RPCs: each request receives one response. `Subscribe` is a server-streaming RPC: the client makes one request and the server keeps its HTTP/2 response stream open, sending each new topic message. HTTP/2 multiplexes independent RPC streams over one connection and supports the long-lived subscription without polling. The local demonstration uses unencrypted HTTP/2 (h2c); use TLS in production.

The HTTP and gRPC brokers run independently. HTTP Task 1/2/3 remains on port 8080, uses JSON over `HttpListener`, and has durable storage and publisher authentication. The gRPC broker uses generated protobuf messages and HTTP/2, has its own persistent histories, and authenticates only publishing RPCs through metadata. It exposes no REST endpoints. The two servers do not share runtime state or storage.

### Delivery and concurrency

Each gRPC topic has its own lock, next ID, in-memory accepted-message history, subscriber set, and FIFO `Channel` queue. Under the topic lock, `Publish` assigns the next topic-local ID and UTC timestamp, appends the message to history, snapshots current subscribers, and enqueues a delivery batch. It then immediately returns the ID; it does not wait for subscribers to read the message. One background consumer per topic forwards each batch into each subscriber's private channel. Each `Subscribe` handler is the sole writer to its own gRPC response stream. A slow subscriber can accumulate work in its own queue without blocking publication or other subscribers. New subscribers receive only messages published after registration. Cancellation removes the subscriber safely.

The server validates topic and sender names and returns gRPC `InvalidArgument` for invalid requests. RPC request outcomes and each delivery are logged with UTC timestamp, client, topic, message ID, and result. A dash marks fields that do not apply. In-memory history and topic counts reset when the gRPC broker stops; persistence is a later task.

### Build and run

From the `lab4` directory, restore and build the full solution, including the existing HTTP projects:

```powershell
dotnet restore MessageBroker.sln
dotnet build MessageBroker.sln
```

Copy the demonstration credentials to a local file, resolve both paths from `lab4`, then run the gRPC broker in Terminal 1. It listens on all interfaces at port 5000 by default; pass a different HTTP/2 URL as its first argument to change the address:

```powershell
Copy-Item .\tokens.example.json .\tokens.json
$storagePath = Join-Path (Get-Location).Path 'grpc-data'
$tokensPath = (Resolve-Path .\tokens.json).Path
dotnet run --project Grpc/Broker -- http://0.0.0.0:5000 $storagePath $tokensPath
```

For local-only use, `http://localhost:5000` is also suitable. Start two subscribers in separate terminals and two publishers in separate terminals:

```powershell
dotnet run --project Grpc/Subscriber -- http://localhost:5000 grades
dotnet run --project Grpc/Subscriber -- http://localhost:5000 grades
dotnet run --project Grpc/Publisher -- http://localhost:5000 grades teacher teacher-token
dotnet run --project Grpc/Publisher -- http://localhost:5000 grades admin admin-token
```

Enter `Lab 3 grades are online` in one publisher and `review session at 3` in the other. Both subscribers should print both messages in the same order, for example:

```text
[grades] teacher: Lab 3 grades are online
[grades] assistant: review session at 3
```

The publisher prints the returned ID after each accepted unary call. IDs increase independently per topic. Use the generated-client helper to call `ListTopics` on the running broker without adding a REST endpoint:

```powershell
dotnet run --project Grpc/IntegrationTests -- --list-topics http://localhost:5000
```

It prints lines such as `grades: 2`. The same helper project is used by the integration suite; its default mode runs the full gRPC checks against the supplied broker address.

### LAN demonstration

On the broker computer, allow inbound TCP port 5000 in Windows Firewall from an elevated PowerShell prompt if required:

```powershell
New-NetFirewallRule -DisplayName "Lab 4 gRPC broker" -Direction Inbound -Protocol TCP -LocalPort 5000 -Action Allow
```

Run the server bound to all interfaces:

```powershell
dotnet run --project Grpc/Broker -- http://0.0.0.0:5000 $storagePath $tokensPath
```

Find the broker computer's LAN IPv4 address with `ipconfig`. From each publisher/subscriber computer, replace `192.168.1.25` with that address:

```powershell
dotnet run --project Grpc/Subscriber -- http://192.168.1.25:5000 grades
dotnet run --project Grpc/Publisher -- http://192.168.1.25:5000 grades teacher teacher-token
```

The `Grpc.Net.Client` endpoint uses the same HTTP/2 URL. Network isolation or local firewall policy may also need to allow the connection. Plain HTTP/2 is for this local lab only; configure TLS before exposing a production service.

### Screenshot walkthrough

1. Run `dotnet restore MessageBroker.sln` and `dotnet build MessageBroker.sln`; capture the successful solution build.
2. Start the gRPC broker on `http://localhost:5000` and capture its HTTP/2 listening message.
3. Start two `grades` subscribers, then two publishers (`teacher` and `assistant`) in separate terminals.
4. Publish one distinct line from each publisher. Capture both publisher IDs and verify both subscriber windows show both messages in the same FIFO order.
5. Run the `--list-topics` command and capture `grades: 2`. Optionally publish to another topic to show its IDs begin independently at 1.

### Integration tests

The gRPC suite chooses an isolated port, starts the standard `GrpcBroker.dll`, and runs `GrpcIntegrationTests.dll`, which uses generated gRPC clients for all three RPCs. It checks connection, publication IDs, streaming delivery and ordering, concurrent publishers, two subscribers, topic isolation, independent IDs, no-subscriber publishing, no historical replay, disconnect handling, prompt publish responses, topic sizes, invalid-request statuses, and broker logs. Processes and temporary test output are cleaned up afterward.

Run all test suites from `lab4` after building:

```powershell
dotnet restore MessageBroker.sln
dotnet build MessageBroker.sln
./tests/Integration.Tests.ps1
./tests/Restarts.Tests.ps1
./tests/Strangers.Tests.ps1
./tests/Grpc.Integration.Tests.ps1
./tests/Grpc.Restarts.Tests.ps1
```

The three HTTP suites continue to verify the existing 46 Part 1 checks. The gRPC suites use generated clients and standard per-project output folders; the gRPC restart suite uses temporary storage and does not rely on REST endpoints or configured environment variables.

## Part 2 - gRPC, Task 2: Restarts

### Storage and recovery

The gRPC broker now stores each accepted topic history in its own JSON file below `<storage-directory>/topics/`. The default storage directory is `grpc-data/`; set another location with the Broker's second command-line argument or `GRPC_BROKER_STORAGE_DIR`. This store is separate from the HTTP broker's `data/` directory. Topic names are converted to lowercase SHA-256 filenames, so topic content cannot become a path or escape the storage directory.

Each JSON message retains `id`, `topic`, `sender`, `body`, and `time`. The timestamp is written as the protobuf JSON RFC 3339 string, preserving the original UTC timestamp value and nanosecond precision; it is restored with the protobuf JSON parser. Startup creates the topic directory, removes and logs leftover `*.tmp` files, validates each committed history and its hashed filename, then restores every message, topic count, and highest ID before Kestrel starts accepting RPC calls. Newly connected subscribers still receive only messages published after they subscribe, not restored history.

For each publication, while holding that topic's lock, the broker prepares a complete replacement history, writes it to a uniquely named temporary file in the same directory, flushes it to disk, and closes it. It atomically replaces an existing JSON file or moves the completed file into place for a new topic. Only after persistence succeeds does the broker update memory and enqueue the FIFO delivery batch. A persistence failure is logged and returns gRPC `Unavailable`; it does not consume an ID, update accepted history, or deliver that message. Invalid or corrupted committed JSON is logged and prevents startup instead of being overwritten.

### Manual demonstration

From the `lab4` directory, build and start the broker with a dedicated gRPC store:

```powershell
dotnet restore MessageBroker.sln
dotnet build MessageBroker.sln
if (-not (Test-Path .\tokens.json)) { Copy-Item .\tokens.example.json .\tokens.json }
$storagePath = Join-Path (Get-Location).Path 'grpc-restarts-demo-data'
$tokensPath = (Resolve-Path .\tokens.json).Path
dotnet run --project Grpc/Broker -- http://localhost:5000 $storagePath $tokensPath
```

In separate terminals, start two publishers and send two messages to `grades`:

```powershell
dotnet run --project Grpc/Publisher -- http://localhost:5000 grades teacher teacher-token
dotnet run --project Grpc/Publisher -- http://localhost:5000 grades admin admin-token
```

Enter `grade one` in the teacher publisher and `grade two` in the admin publisher; the returned IDs should be 1 and 2. In another publisher terminal, publish to a different topic:

```powershell
dotnet run --project Grpc/Publisher -- http://localhost:5000 news admin admin-token
```

Enter `news one`; its ID should be 1. List counts through the generated client and inspect the persisted JSON files:

```powershell
dotnet run --project Grpc/IntegrationTests -- --list-topics http://localhost:5000
Get-ChildItem -Path (Join-Path $storagePath 'topics\*.json') | ForEach-Object { Get-Content $_.FullName -Raw | ConvertFrom-Json | Format-Table id,topic,sender,body,time }
```

Expected counts are `grades: 2` and `news: 1`. Capture the accepted IDs, counts, and stored message fields/timestamps. In the broker terminal, type `exit` for a normal shutdown, then restart with the same address and storage directory:

```powershell
dotnet run --project Grpc/Broker -- http://localhost:5000 $storagePath $tokensPath
```

Run `--list-topics` again; both counts should be restored. Publish `grade three after restart` to `grades` and `news two after restart` to `news`; the returned IDs should be 3 and 2 respectively. Capture the restored counts and continued IDs.

To demonstrate forced process termination after completed acknowledgements, publish one more message and confirm its successful ID first. Find the process using the selected gRPC storage path, inspect its ID, then terminate only that broker process:

```powershell
$brokerProcess = Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -match 'GrpcBroker\.dll|Grpc[/\\]Broker' -and $_.CommandLine -like "*$storagePath*" } | Select-Object -First 1
$brokerProcess | Select-Object ProcessId,CommandLine
Stop-Process -Id $brokerProcess.ProcessId -Force
```

Restart the broker with the same command. `ListTopics` and the JSON files should still contain the acknowledged message; the next publish should use the following ID. This is a forced process termination after a completed commit, not a claim that the process was killed during an active file write.

### Restart and failure tests

Run the dedicated generated-client restart suite after building:

```powershell
./tests/Grpc.Restarts.Tests.ps1
```

It uses an isolated port and temporary storage. It covers normal restart, restored fields and timestamps, independent ID continuation, forced termination after acknowledged publications, incomplete-temp cleanup while preserving the original committed file, concurrent persisted publishing, a deterministic storage failure and retry, delivery of only the committed retry, and corrupted committed data refusing startup. The incomplete-write case is an explicit simulation: the test places a partial `.tmp` file beside a valid committed file, restarts the broker, and checks that the temp is removed and committed bytes are unchanged. It does not kill the broker during an active write.

## Part 2 - gRPC, Task 3: Strangers

### Authentication and authorization

Authentication proves the publisher's identity using a Bearer token. Authorization checks whether that configured publisher may publish to the requested topic. The existing HTTP implementation sends the credential in the `Authorization: Bearer <token>` HTTP request header. The gRPC implementation sends the same scheme as a gRPC metadata entry with key `authorization`; it is not part of `PublishRequest` and does not change `broker.proto`. The server reads it from `ServerCallContext.RequestHeaders`. The generated Publisher creates a per-call `Metadata` collection and attaches the value to every Publish RPC.

Missing, malformed, duplicate/ambiguous, or unknown credentials return gRPC `Unauthenticated`. A valid publisher attempting a disallowed topic or a mismatched `sender` returns `PermissionDenied`. These are gRPC RPC statuses, not HTTP 401/403 application responses. The identity and permissions come from the JSON token file; the sender must exactly match the configured name. Broker logs record authentication and authorization outcomes, but never include raw tokens.

`Subscribe` and `ListTopics` do not require authentication. Rejected publications are checked before topic lookup, persistence, ID assignment, and delivery enqueue, so they cannot create a topic, change counts or files, consume an ID, or reach a subscriber. Successful publication still returns only after the existing atomic persistent commit completes.

### Token configuration and startup

Use the tracked `tokens.example.json` demonstration credentials, copied to ignored local `tokens.json`. The gRPC Broker accepts the listen address, storage directory, and token file as its first, second, and third arguments. The equivalent environment variable for the token path is `GRPC_BROKER_TOKENS_FILE`; the second argument or `GRPC_BROKER_STORAGE_DIR` selects storage. Startup validates the complete file before loading storage or accepting RPCs. Missing files, invalid JSON, duplicate tokens, malformed tokens, invalid names, and invalid topic permissions stop startup; authentication is never silently disabled.

From the `lab4` directory, resolve both filesystem paths before launching. This avoids `dotnet run` project-directory differences and keeps the gRPC store separate from HTTP `data/`:

```powershell
if (-not (Test-Path .\tokens.json)) { Copy-Item .\tokens.example.json .\tokens.json }
$storagePath = Join-Path (Get-Location).Path 'grpc-strangers-demo-data'
$tokensPath = (Resolve-Path .\tokens.json).Path
dotnet run --project Grpc/Broker -- http://localhost:5000 $storagePath $tokensPath
```

### Manual demonstration

Keep the broker running in Terminal 1. In Terminal 2, start a subscriber; it connects without credentials:

```powershell
dotnet run --project Grpc/Subscriber -- http://localhost:5000 grades
```

In Terminal 3, publish as the authorized teacher:

```powershell
dotnet run --project Grpc/Publisher -- http://localhost:5000 grades teacher teacher-token
```

Enter `grade one`. Expect `Published; id=1; result=accepted` and `[grades] teacher: grade one` in the subscriber. Then demonstrate a valid identity with a forbidden topic:

```powershell
dotnet run --project Grpc/Publisher -- http://localhost:5000 news teacher teacher-token
```

Enter `news denied`. Expect `gRPC PermissionDenied`; no `news` topic or file is created. The Publisher remains interactive. Demonstrate sender impersonation with:

```powershell
dotnet run --project Grpc/Publisher -- http://localhost:5000 grades admin teacher-token
```

Enter `spoof attempt`. Expect `gRPC PermissionDenied`; the sender cannot be changed from `teacher` to `admin`. Exit that Publisher with Ctrl+C. To demonstrate an unknown token, use `dotnet run --project Grpc/Publisher -- http://localhost:5000 grades teacher wrong-token`, enter a line, and expect `gRPC Unauthenticated`.

Return to the authorized teacher Publisher and send `grade two`. It should be accepted as ID 2, proving that forbidden and spoofed requests consumed no IDs and reached no subscribers. A valid multi-topic publisher can use:

```powershell
dotnet run --project Grpc/Publisher -- http://localhost:5000 news admin admin-token
```

Enter `news one`; expect ID 1. List topics without authentication and inspect persistent histories:

```powershell
dotnet run --project Grpc/IntegrationTests -- --list-topics http://localhost:5000
Get-ChildItem -Path (Join-Path $storagePath 'topics\*.json') | ForEach-Object { Get-Content $_.FullName -Raw | ConvertFrom-Json | Format-Table id,topic,sender,body,time }
```

The list should show `grades: 2` and `news: 1`; the subscriber should show only the two accepted grades messages. Capture the broker, Publisher statuses, public subscriber output, counts, and stored files for the report. Authentication metadata is separate from the unchanged protobuf message format.

Type `exit` in Terminal 1 for a normal shutdown, then restart with the same absolute paths:

```powershell
dotnet run --project Grpc/Broker -- http://localhost:5000 $storagePath $tokensPath
dotnet run --project Grpc/IntegrationTests -- --list-topics http://localhost:5000
```

The restored list should still show `grades: 2` and `news: 1`. Publishing `grade three after restart` with the teacher credentials should return ID 3; the forbidden teacher-on-news request must still return `PermissionDenied`. Inspect the JSON again and capture the preserved history and continued ID.

### Integration tests

Run all six suites from `lab4`:

```powershell
dotnet restore MessageBroker.sln
dotnet build MessageBroker.sln
.\tests\Integration.Tests.ps1
.\tests\Restarts.Tests.ps1
.\tests\Strangers.Tests.ps1
.\tests\Grpc.Integration.Tests.ps1
.\tests\Grpc.Restarts.Tests.ps1
.\tests\Grpc.Strangers.Tests.ps1
```

The gRPC Strangers suite uses the actual generated clients and Metadata, plus the real gRPC Publisher. It covers allowed/forbidden topics, missing, unknown, malformed and duplicate metadata, impersonation, unchanged IDs/files/counts for rejected calls, public Subscribe/ListTopics, authentication after restart, invalid token configuration startup, log redaction, and interactive Publisher status output. Every test uses isolated ports, storage, and credentials. Plain HTTP/2 and the example tokens are for controlled laboratory use only. Production credentials must be protected and the service must use TLS.