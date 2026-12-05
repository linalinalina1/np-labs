# Coffee Shop — Laboratory Work 2

**All four laboratory tasks are implemented** in C#/.NET 8. The console TCP server supports simultaneous clients, a processor-sized preparation pool, a FIFO order queue, provider deliveries/low-stock alerts, and cancellation with full stock restoration on disconnect. The applications retain the minimalist console design and asynchronous notifications. Task 4 also adds resilient protocol handling and clean console termination after server loss.

The implementation follows the supplied detailed text requirements. The referenced laboratory PDF was not present in the workspace or supplied attachments.

## Prerequisites and build

Install the .NET 8 SDK. No third-party packages are required. `global.json` selects SDK 8.0.427 or a later patch; adjust it to your installed .NET 8 SDK if necessary.

Run these commands from the repository directory:

```powershell
dotnet build CoffeeShop.sln
```

In terminal 1, start the server (choose any available port from 1 to 65535):

```powershell
dotnet run --project CoffeeShop.Server -- 5000
```

In terminal 2, start the client:

```powershell
dotnet run --project CoffeeShop.Client -- 127.0.0.1 5000
```

For another machine, use the server's IPv4 address and allow the selected TCP port through its firewall. The server listens on all IPv4 interfaces. Client arguments are a literal IP address and a port.

## Commands and protocol

Commands and product names are case sensitive. Type one command per line:

| Client command | Server response |
| --- | --- |
| `MENU` | `MENU coffee=30(4s) tea=25(3s) croissant=20(2s)` (example stock) |
| `ORDER coffee=1 tea=1 croissant=2` | `ACCEPTED id=1 seconds=11` or `REFUSED <reason>` |
| `QUIT` | `BYE`, then disconnect |
| Other input | `ERROR <instructions>` |

The server first sends `WELCOME <instructions>`. When preparation finishes it sends `READY id=<id>` independently of subsequent commands. Stock starts at a random 10–50 units for each product and is printed in the server console. Coffee takes 4 seconds per unit, tea 3, and croissants 2.

The table above documents wire messages; the client formats them into tables and status blocks. Example successful session (initial quantities vary; ASCII fallback shown):

```text
  > MENU

  AVAILABLE PRODUCTS

  Product            Stock      Prep
  ----------------------------------------------
  Coffee                30        4s
  Tea                   25        3s
  Croissant             20        2s

  > ORDER coffee=1 tea=1 croissant=2

  + ORDER ACCEPTED

    Order ID        #1
    Preparation     11 seconds
    Status          Preparing...

  ----------------------------------------------

  + ORDER #1 READY

    Your order is ready for pickup.

  ----------------------------------------------
```

Acceptance is sent immediately. READY arrives about 11 seconds later because `1×4 + 1×3 + 2×2 = 11`. No additional command is needed to receive READY. The next command prompt appears after the immediate server response. Interactive input uses intercepted keystrokes and a synchronized editable line: READY clears the active prompt, prints its notification, then restores the prompt and partially typed command. Backspace edits the command; long commands show their trailing portion while being edited to avoid wrapping. Redirected input continues to use `Console.ReadLine`, without prompts.

Interactive terminals use subtle colors, Unicode separators, and status symbols when the output encoding supports them. Other encodings and redirected output use ASCII equivalents; redirected output omits prompts and colors. Set `NO_COLOR` to disable colors. Status headings remain understandable without color. In the VS Code integrated terminal, use a UTF-8-capable terminal/font for Unicode symbols.

Example insufficient stock (following the session above):

```text
  > ORDER tea=1 coffee=999

  ! ORDER REFUSED

    Product         Coffee
    Requested       999
    Available       29

    Reason: Insufficient stock.
```

The entire order is refused without deducting tea or coffee. Unknown products and missing, non-integer, zero, negative, or excessively large quantities are refused. Repeated products are combined before validating stock. Accepted orders deduct all stock immediately and receive sequential IDs starting at 1; refused orders do not consume IDs.

Multiple clients share one stock inventory. Each client can request MENU or place another ORDER while earlier orders are queued or preparing; there is no longer a busy refusal. Exactly `Environment.ProcessorCount` workers prepare orders, with further orders waiting in FIFO order. Task 4 cancels a disconnected client's unfinished orders and restores every reserved item exactly once. Completed orders remain deducted. Restarting the server resets stock and IDs.

All connection, disconnection, menu, acceptance, refusal, completion, invalid-command, and session-error logs include the client's IP and port. Startup/bind errors have no client endpoint because no session exists yet.

## TCP framing

Only `System.Net.Sockets.Socket` is used for networking, directly calling `Send` and `Receive`. No TcpListener, TcpClient, NetworkStream, HTTP, or WebSockets are used.

Every message is UTF-8 text ending in a single LF (`\n`). CRLF input is also accepted. The shared `LineConnection` retains bytes until LF and preserves unread bytes for the next message. It decodes UTF-8 strictly only after a full line is assembled, so both fragmented messages (including split UTF-8 characters) and combined messages work. A send loop handles partial sends; a lock prevents responses and READY notifications from interleaving bytes. Lines exceeding 8192 bytes, invalid UTF-8, and incomplete lines at EOF receive an error when safely possible and cause a logged disconnect of only that connection.

The server receives commands on one independent thread per client. Persistent preparation workers wait for cancellable `Task.Delay` timers, without blocking client handlers or creating per-order workers. The client receives responses on its main thread and reads keyboard input on a background thread, so READY appears without pressing Enter.

## Files and responsibilities

```text
CoffeeShop.sln                         All five projects
global.json                            .NET 8 SDK selection
.gitignore                             Excludes build output
CoffeeShop.Common/
  CoffeeShop.Common.csproj
  LineConnection.cs                    Newline framing and complete sends
  Terminal.cs                          Shared spacing, colors, and tables
  ConsoleInput.cs                      Shared synchronized editable prompt
  ProtocolException.cs                 Fatal framing errors
  SocketSettings.cs                    TCP keepalive configuration
CoffeeShop.Server/
  CoffeeShop.Server.csproj
  Program.cs                           Server argument validation and startup
  ShopServer.cs                        Continuous accept loop and session threads
  ClientSession.cs                     One connection, commands, safe READY delivery
  QueuedOrder.cs                       Order ID, duration, and owning client session
  OrderQueue.cs                        Locked FIFO producer-consumer queue
  WorkerPool.cs                        Fixed persistent preparation threads
  AssemblyInfo.cs                      Internal test access
  ServerDisplay.cs                     Startup stock and categorized event logs
  CoffeeShop.cs                        Products, stock, validation, IDs, timing
  ProviderNotifications.cs             Ordered provider messages outside stock lock
CoffeeShop.Client/
  CoffeeShop.Client.csproj
  Program.cs                           Client argument validation and startup
  ConsoleClient.cs                     Interactive input and independent receive
  ClientDisplay.cs                     Response blocks and command prompt
CoffeeShop.Provider/
  CoffeeShop.Provider.csproj
  Program.cs                           Provider arguments and startup
  ProviderConsole.cs                   TCP role handshake, input, asynchronous receive
  ProviderDisplay.cs                   Delivery tables and low-stock notifications
CoffeeShop.Tests/
  CoffeeShop.Tests.csproj
  Program.cs                           Dependency-free validation and TCP checks
  Task2Tests.cs                        Stock races, workers, FIFO, concurrent clients
  TestSupport.cs                       Temporary servers and real Socket test peers
  ConcurrencyDemo.cs                    More-clients-than-workers TCP demonstration
  Task3Tests.cs                        Deliveries, alerts, races, provider executable
  ProviderDemo.cs                      Reproducible Task 3 scenarios over real TCP
  Task4Tests.cs                        Cancellation, refunds, malformed input, A–E demos
  TestConsole.cs                       Real client/provider subprocess checks
README.md                              Usage and defense demonstration
```

## Verification and laboratory demonstration

Run the automated executable checks (a failure throws and exits unsuccessfully):

```powershell
dotnet build CoffeeShop.sln
dotnet run --project CoffeeShop.Tests --no-build
```

The Task 1 regression checks retain validation, atomic rejection, repeated products, stock deduction, sequential IDs, the 11-second calculation, fragmented/combined TCP commands, immediate acceptance, delayed READY, disconnect, prompt rendering, and a real redirected console client. The former busy-refusal assertion now verifies acceptance of an additional order while preparation continues, as required by Task 2. The server-mode assertion now expects Task 2.

The Task 2 checks add simultaneous clients and menus, multiple outstanding orders, a slow partial request, production worker count, parallel preparation, deterministic FIFO and saturation checks, last-item races, unique IDs, whole-order rejection, private READY routing, and concurrent sends containing multibyte UTF-8. A real TCP run also connects more clients than workers and compares QUEUED/STARTED logs. Tests launch temporary local servers and terminate only those processes afterward. Allow roughly a minute for the full Task 1–4 suite on a typical multi-worker machine. Temporary port selection has a small unavoidable bind race with other local processes.

Worker saturation unit tests use event gates instead of timing guesses. The real TCP queue test uses the production server classes and processor-count worker pool with test-only deterministic inventory, ensuring enough items even on machines with more than 150 logical processors. Production startup still generates 10–50 units per product; no worker-count or stock override was added to the production CLI.

For the defense:

1. Start the server and point out the three random stock values.
2. Connect the client and run `MENU`; compare it with the server console.
3. Run `ORDER coffee=1 tea=1 croissant=2`. Explain the 11-second estimate and immediate acceptance.
4. Run `MENU` during preparation to show all deductions. Wait without typing to show READY.
5. Run `ORDER tea=1 coffee=999`, then `MENU`, to show whole-order rejection and unchanged stock.
6. Try `ORDER cake=1`, `ORDER tea=0`, `ORDER tea=-1`, `ORDER tea=abc`, and `ORDER tea`.
7. Explain the receive buffer and partial-send loop in `LineConnection.cs`; run the checks to demonstrate fragmented/combined messages.
8. Use `QUIT` and show connection/disconnection and order logs on the server.

## Scope

Tasks 1–4 are implemented. Bonus features, databases, persistence, automatic reconnection, and durable recovery across a server crash are outside this laboratory implementation. There is no manual order-cancellation command; Task 4 cancellation is triggered by connection failure, QUIT, or server shutdown.

## Task 1 and Task 2 responsibilities

| Task 1 retained | Task 2 extension |
| --- | --- |
| Direct Socket API and UTF-8 newline framing | Independent simultaneous client session threads |
| MENU, ORDER, QUIT and the same wire responses | Several outstanding orders per client |
| Product validation and per-item preparation times | Stock checks/deductions and IDs protected by one lock |
| Immediate acceptance, stock reservation, READY | Exactly one persistent worker per logical processor |
| Console tables, status blocks, editable prompt | FIFO producer-consumer queue and worker activity logs |

Client handlers are **producers**. They validate orders and reserve stock, send acceptance immediately, then enqueue the order with its owning `ClientSession`. An accepted order is enqueued even if its acceptance cannot be delivered. Sending acceptance before enqueueing prevents READY from overtaking acceptance on the wire.

Workers are **consumers**. They take the oldest waiting order and prepare one complete order at a time. `Monitor.Wait` releases the queue lock while it is empty; `Monitor.Pulse` wakes a consumer when a producer adds work. The same workers take subsequent orders; there is no per-order worker creation. FIFO applies to actual dequeue order, not completion order. Under concurrency, assigned IDs and acceptance arrival order can differ from enqueue order, so compare QUEUED and STARTED IDs rather than assuming ID order is FIFO.

Stock validation, all deductions, and ID assignment share one lock; MENU uses that lock to obtain a consistent snapshot. Queue operations have their own short critical section. Network sends and preparation never hold the stock lock. Each connection reuses `LineConnection`'s send lock and partial-send loop, so a MENU response and READY cannot interleave bytes. Console output uses the shared console lock. A five-second socket send timeout prevents an unresponsive reader from blocking a sender forever. Session receives are independent of the accept loop and worker pool.

## Run several clients

Build once and start the server in terminal 1:

```powershell
dotnet build CoffeeShop.sln -c Release
dotnet run --project CoffeeShop.Server -c Release --no-build -- 5000
```

Run this in terminals 2, 3, and as many additional terminals as needed:

```powershell
dotnet run --project CoffeeShop.Client -c Release --no-build -- 127.0.0.1 5000
```

The server reports actual runtime values, for example on a 16-logical-processor machine:

```text
    Mode            Multiple clients (Task 2)
    Workers         16
    Queue           FIFO
```

In one client, submit `ORDER coffee=1 tea=1 croissant=2`, then MENU, then `ORDER tea=1` without waiting for READY. In another client, submit `ORDER croissant=1`. All clients remain interactive; a client sees only its own order IDs in READY notifications. On a multi-worker machine, shorter orders can finish before earlier longer orders.

Server activity looks like this (timestamps, endpoints, IDs, and worker assignment vary):

```text
  [18:20:05] ACCEPTED    127.0.0.1:51001 | Order #1 | Preparation: 11s
  [18:20:05] QUEUED      127.0.0.1:51001 | Order #1
  [18:20:05] STARTED     127.0.0.1:51001 | Worker 1 | Order #1
  [18:20:06] ACCEPTED    127.0.0.1:51002 | Order #2 | Preparation: 2s
  [18:20:06] QUEUED      127.0.0.1:51002 | Order #2
  [18:20:06] STARTED     127.0.0.1:51002 | Worker 2 | Order #2
  [18:20:08] READY       127.0.0.1:51002 | Worker 2 | Order #2 | Completed
```

## Demonstrate more clients than workers

Start a **fresh local production server** as above, then run the real TCP demonstration in another terminal:

```powershell
dotnet run --project CoffeeShop.Tests -c Release --no-build -- --demo 127.0.0.1 5000
```

The harness opens `Environment.ProcessorCount + 2` ordering clients plus one menu observer. It reads actual stock, constructs valid one- or two-item orders, and releases all producers together. On a 16-worker machine this creates 18 ordering clients. It prints each acceptance, requests MENU during preparation, and waits for each client's private READY. Keep the server console visible: every accepted order gets QUEUED; only 16 at a time can prepare; waiting orders get STARTED as workers finish. Compare the sequence of QUEUED IDs with STARTED IDs to show FIFO consumption, then point out that READY completion order can differ.

Use the same processor-count environment for the local server and harness and avoid other buyers during this demonstration. Each run consumes stock. Restart the server before repeating. If total remaining stock is below `workers + 2`, the production-stock demonstration explains the shortage and stops. On very large machines the maximum random inventory (150 total units) may be too small for this particular demonstration. Run the automated TCP queue test below, which uses deterministic test inventory and the full production worker count, instead. Neither path reduces production workers.

## Run Task 2 checks and reproduce stock races

```powershell
# Full Task 1–4 suite
dotnet run --project CoffeeShop.Tests -c Release --no-build

# Task 2 suite only, including real TCP queue demonstration
dotnet run --project CoffeeShop.Tests -c Release --no-build -- --task2

# Deterministic last-croissant races and a real TCP last-coffee race
dotnet run --project CoffeeShop.Tests -c Release --no-build -- --race-only
```

The isolated stock test starts with one croissant and races two producers twenty times: exactly one acceptance, one refusal, and zero remaining stock are required each time. The real TCP race starts its own server, purchases all but one coffee using the existing ORDER command, and releases two connected clients to compete for the last coffee. It checks exactly one acceptance, one refusal reporting `available=0`, and unchanged stock after a subsequent refused multi-product order. A separate 100-producer test verifies unique sequential accepted IDs and no negative stock. The race test terminates its own server afterward; it does not connect to your demonstration server.

## Task 2 limits

The FIFO queue is in memory and unbounded, and each connected client has a dedicated handler thread; this is intended for the laboratory rather than unbounded production traffic. A worker's READY send may briefly occupy that worker until delivery, socket closure, or the send timeout. Task 4 now cancels unfinished work on disconnect. Ctrl+C stops admission, disconnects sessions, refunds unfinished work in memory, and wakes preparation workers before exit; state is not persisted.

## Task 3 — Provider

Start the server, client, and provider in three separate terminals:

```powershell
# Build once from the repository directory
dotnet build CoffeeShop.sln -c Release

# Terminal 1
dotnet run --project CoffeeShop.Server -c Release --no-build -- 5000

# Terminal 2 (repeat in more terminals for more buyers)
dotnet run --project CoffeeShop.Client -c Release --no-build -- 127.0.0.1 5000

# Terminal 3
dotnet run --project CoffeeShop.Provider -c Release --no-build -- 127.0.0.1 5000
```

The provider automatically sends `ROLE PROVIDER` and displays an active Provider status only after acceptance. Only one provider can register at a time. A second provider receives a clear error and the provider executable exits unsuccessfully. That rejected connection retains ordinary privileges at the protocol level. QUIT or connection cleanup releases the slot so another provider can register.

**Role identification is not secure authentication.** There are no passwords, tokens, or accounts: any connection that can send `ROLE PROVIDER` can claim the free provider role. Permissions are checked against the server's registered session, rather than trusting which executable sent a command. An ordinary client issuing DELIVER receives `ERROR Delivery refused: Register with ROLE PROVIDER before using DELIVER.` and stock stays unchanged.

The provider supports `DELIVER`, `MENU`, and `QUIT`. Command names and product names are case sensitive. Example:

```text
  > DELIVER coffee=20 croissant=10

  + DELIVERY ACCEPTED

  Product            Added   New Stock
  ----------------------------------------------
  Coffee                20          24
  Croissant             10          13

  Stock updated successfully.
```

This example assumes starting stocks of coffee=4 and croissant=3. The actual table always uses the server's added quantities and captured new stock. Confirm it from a buyer with MENU. Invalid items, unknown products, nonpositive/non-integer/missing quantities, aggregate quantity overflow, and stock addition overflow reject the entire delivery, leaving all products unchanged. Duplicate products within a delivery are combined before applying the update. Stock can exceed its original 50-unit range after deliveries, but available stock plus unfinished reservations for each product is limited to `Int32.MaxValue`, preserving capacity for full Task 4 refunds. Preparation totals use 64-bit arithmetic; workers split very long waits into supported cancellable timer intervals without changing preparation times.

## Task 3 protocol additions

The existing Task 1/2 commands, responses, newline framing, and send synchronization remain compatible. The new messages are:

| Direction | Message | Meaning |
| --- | --- | --- |
| To server | `ROLE PROVIDER` | Claim the single provider slot |
| To provider | `ROLE ACCEPTED PROVIDER` | Registration succeeded |
| To provider | `ERROR A provider is already registered.` | Slot unavailable; no role granted |
| To server | `DELIVER coffee=20 croissant=10` | Add stock, provider only |
| To provider | `DELIVERED coffee=20:24 croissant=10:13` | Each item is `product=added:newStock` |
| To requester | `ERROR Delivery refused: <reason>` | Delivery rejected without any stock mutation |
| To provider | `ALERT coffee=4` | Automatic low-stock snapshot/crossing for one product |

Every message is UTF-8 terminated by LF. Alerts and command responses can share a receive buffer or be fragmented across receives. A delivery confirmation is a snapshot of stock at that delivery's commit; a subsequent order can change the value before the provider displays it.

## Low-stock semantics and synchronization

**Below 5 means 0–4. Exactly 5 never triggers an alert.** During normal operation, the server notifies when a successful order changes a product from 5 or more to below 5. Further orders while that product remains low do not repeat alerts. A delivery that returns stock to 5 or more rearms the next crossing. Several low products produce separate alerts.

When a provider registers, it immediately receives a snapshot for every product currently below 5, without requesting MENU or entering a command. The stock itself preserves low conditions while no provider exists. Registration and snapshot capture use the same lock as orders and deliveries, so an order racing registration is represented either in the snapshot or by the following crossing event, with no gap or duplicate. Restocking before registration means the product is no longer low and does not need a historical alert.

The existing stock lock now also protects delivery validation/addition, the provider registration reference, connection role updates, and alert decisions. Under that lock, operations append immutable messages to `ProviderNotifications`' FIFO. One background sender drains it **without acquiring the stock lock**. Registration acknowledgment precedes its snapshot; crossing events and delivery confirmations are transmitted in synchronized stock-mutation order. An already queued alert describes the historical crossing; a later delivery confirmation follows it with the newer stock. No network send or preparation delay holds the stock lock.

The notification sender is separate from the unchanged processor-sized **preparation** pool. It starts lazily when first needed. It uses the same per-session `LineConnection` as command handlers and preparation workers, so concurrent complete messages cannot interleave bytes. Delivery acceptances/refusals, provider registration/disconnection, LOW STOCK crossings, and sent ALERT events are logged with endpoints and synchronized console output.

`ConsoleInput` contains the existing prompt editor reused by both interactive applications. Asynchronous READY/ALERT messages clear and restore the active prompt and partial command under the output lock. They do not release a command that is waiting for its immediate response. Input remains responsive without duplicate prompt lines.

## Task 3 laboratory scenarios

For a reproducible automated demonstration, start a fresh normal server with no other provider or buyers, then run:

```powershell
dotnet run --project CoffeeShop.Tests -c Release --no-build -- --provider-demo 127.0.0.1 5000
```

The harness connects using the real TCP protocol and establishes conditions using ordinary orders/deliveries. Normal production stock generation remains 10–50 per product. It performs all three scenarios and prints PASS results:

1. **A — Delivery:** Registers a provider, delivers `coffee=20 croissant=10`, verifies additions, and prints the buyer's updated MENU.
2. **B — Crossing:** Uses the actual menu to buy coffee down to exactly 5, then buys one more. The provider receives `ALERT coffee=4` automatically.
3. **C — Late provider:** Disconnects the provider, buys tea down to 2, then registers a new provider. Without another provider command, it receives `ALERT coffee=4` and `ALERT tea=2`.

The demonstration finishes after alerts/acceptances. With Task 4, its buyer's subsequent disconnect cancels and refunds any unfinished demonstration orders. Restart the demonstration server before repeating so the initial conditions remain clear.

For a manual console demonstration, use a fresh server and start buyer and provider as above:

1. In the provider console, enter `DELIVER coffee=20 croissant=10`. In the buyer console, enter MENU and compare the new quantities.
2. To establish a known coffee stock, restart the server with a buyer and provider connected. Read coffee quantity `N` from MENU. In the buyer, send `ORDER coffee=<N minus 5>` (substitute the calculated integer), then `ORDER coffee=1`. The provider should immediately show a yellow LOW STOCK ALERT with Coffee=4; no provider input is needed.
3. Quit the provider. Read tea quantity `T` from MENU and send `ORDER tea=<T minus 2>` from the buyer. Start the provider executable again. It immediately shows current Coffee=4 and Tea=2 alerts.

Example alert display (ASCII fallback):

```text
  ----------------------------------------------

  ! LOW STOCK ALERT

  Product          Remaining
  Coffee                   4

    Threshold       Below 5
  Restocking recommended.

  ----------------------------------------------
```

## Task 3 tests and remaining limits

```powershell
# Build and run every Task 1–4 test
dotnet build CoffeeShop.sln -c Release
dotnet run --project CoffeeShop.Tests -c Release --no-build

# Provider tests and A/B/C demonstration only (launches isolated temporary servers)
dotnet run --project CoffeeShop.Tests -c Release --no-build -- --task3
```

Task 3 tests use injected stock of 5 for deterministic threshold cases and 1000 for concurrent TCP additions/deductions. The test-only server entry point does not alter normal production initialization. Tests cover role permissions, second-provider rejection, replacement after QUIT and abrupt socket closure, one/multiple/repeated products, invalid atomic deliveries, stock/quantity overflow, exact threshold boundaries, rearming, late multi-product snapshots, ordinary-client isolation, fragmented/combined commands, alert/response framing, the provider executable, and prompt preservation during several alerts. Twenty registration/order races check exactly one alert; twenty order/delivery races check both valid synchronized event sequences. Sixty TCP purchases and sixty deliveries must leave the original stock unchanged. The production-stock A/B/C demonstration is also run against a fresh temporary production server.

The provider-notification queue is in memory and unbounded. A slow provider may delay later provider notifications until its send completes, the socket closes, or the send times out; buyers and the stock lock remain independent. There is no durable alert history or automatic reconnection. Alerts on a later connection reflect **current** low stock. Task 4 now supplies cancellation, stock restoration, and session cleanup as described below.

## Task 4 — When Things Go Wrong

Each accepted network order retains its original product quantities and owning session, and follows this lifecycle:

```text
Queued ──worker dequeue──> Preparing ──completion wins──> Completed
   │                          │
   └────disconnect─────────────┴──────> Cancelled + full refund
```

Sessions track only unfinished orders; completed/cancelled work leaves that tracking set. A session is finalized once even if its receiver, a worker, and the provider-notification sender all discover the same failure. Finalization removes it from active session tracking, releases the provider slot if applicable, and cancels all its unfinished orders. Ordinary QUIT, EOF, reset, detected network errors, fatal framing errors, abrupt client process exit, and graceful server shutdown all use this cleanup path.

Cancellation and completion choose their terminal state atomically under the shared stock lock. Cancellation restores the **entire original quantity**, including a partly prepared order, then signals its cancellation token. A worker waiting on a cancellable timer wakes promptly and takes another order. Completed orders are not restored, even if a subsequent READY send fails. Cancelled queued entries are marked immediately and skipped on dequeue without preparation; remaining valid orders retain FIFO order. Cancelled entries may remain physically in the queue until consumers reach them, but do not count as waiting valid work.

Preparation progress is never reused: reordering returned products incurs their full normal preparation time. Order IDs are not reused after cancellation.

## Stock restoration and lock ordering

The stock lock protects available quantities, per-product reservation totals, active sessions, unfinished-order sets, order state, provider registration, and alert decisions. Restoration adds only that order's quantities; it does not overwrite a prior stock snapshot. Duplicate cancellation is a no-op. Concurrent deliveries and purchases therefore remain intact.

The invariant is `available + unfinished reservations <= Int32.MaxValue` for each product. DELIVER rejects an addition that would consume refund headroom. This allows full refunds without clamping, losing products, or overflowing an integer. Completion releases its reservation headroom; cancellation transfers the reservation back to available stock. A refund reaching 5 or more naturally rearms the next low-stock crossing.

Important lock directions:

- **Session lifecycle → stock:** completion, disconnect, and refund decisions.
- **FIFO queue → stock:** dequeue/start or skip a cancelled record.
- Stock operations never acquire a session/queue lock. Notification dispatch does not hold the stock lock.
- Terminal output is synchronized; no terminal renderer calls back into the stock store.

READY dispatch shares the session lifecycle gate with finalization. Completion must win while that gate is open before sending; no READY send starts after the session is finalized, and a winning cancellation prevents READY. A send already in progress may have delivered bytes before disconnection is detected; TCP delivery does not undo a committed completion. For transport failure, closing the socket interrupts a blocked send before cleanup waits for the lifecycle gate. Socket sends, preparation timers, worker joins, and notification-thread joins never hold the stock lock.

## Invalid requests and framing failures

The existing valid commands remain unchanged. Unknown commands, missing arguments, malformed product entries, invalid/overflowing quantities, and empty requests receive ERROR or REFUSED and the connection remains usable. Valid duplicate products are still aggregated, as in Tasks 1–3; malformed or overflowing duplicate entries reject the whole transaction. Embedded control characters are rejected. Error previews are bounded so an invalid request at the message-size boundary cannot create an oversized error response. Logs sanitize control characters and limit long details.

`LineConnection.MaximumMessageBytes` is **8192 bytes before LF**, including an optional CR. The limit is enforced while accumulating bytes even if no newline arrives; the receive buffer cannot grow indefinitely. An otherwise valid line exactly at the limit is accepted. UTF-8 decoding is strict: malformed byte sequences are never silently replaced. An oversized line, invalid UTF-8 line, or incomplete line at EOF is fatal for that session. Its unfinished orders are cancelled first; an error is sent when safely possible, then only that connection closes. Other sessions, workers, stock, and the provider remain operational.

## Failure detection and console termination

Receive returning zero detects a graceful peer close. Socket errors detect resets and other reported failures. Keepalive is enabled on server, client, and provider sockets, requesting 30 seconds idle, 5 seconds between probes, and 3 failed probes where supported. Platforms that reject advanced options retain the available OS keepalive behavior/defaults.

**Silent network loss is not necessarily detected immediately.** Keepalive timing is approximate and depends on OS support, networking, and intermediaries; send/receive errors may reveal failure earlier. There is no application heartbeat, automatic reconnect, or guarantee of instant partition detection. Refunds occur when failure is detected, not at an unknowable instant when the cable was removed.

Both applications keep socket reception independent of keyboard input. Interactive input checks available keys and waits at most 25 ms on a stop signal between checks; Stop wakes that wait immediately and clears the prompt. Incoming READY/ALERT messages still preserve partially typed text. If the server disappears, the receive loop signals Stop, displays a yellow SERVER DISCONNECTED message, and exits cleanly without another prompt or waiting for Enter.

Redirected input continues to use a background `Console.ReadLine`, which cannot be reliably interrupted on every platform. The thread is a background thread, never required for process exit, cannot print another prompt after Stop, and checks the stopped state before sending a command. Automated tests leave stdin open while killing the server to verify both applications still exit. No reconnect is attempted.

Press **Ctrl+C** in the server terminal for a graceful stop. The accept socket closes, active sessions finalize, unfinished work is cancelled/refunded in memory, cancelled queue entries are drained, and persistent workers exit. A process crash/forced kill closes TCP connections but loses all server memory; durable server-crash recovery is outside scope.

## Task 4 automated demonstrations

Build once, then run these self-contained scenarios. Each starts its own isolated server(s), leaves your existing server untouched, and cleans up only processes it created:

```powershell
dotnet build CoffeeShop.sln -c Release

# All Task 1–4 tests
dotnet run --project CoffeeShop.Tests -c Release --no-build

# Task 4 tests / all scenarios
dotnet run --project CoffeeShop.Tests -c Release --no-build -- --task4

# A/B: queued + preparing cancellation, refunds, races, client process kill
dotnet run --project CoffeeShop.Tests -c Release --no-build -- --task4-demo cancellation

# C: provider failure, unchanged buyer work, replacement provider alerts
dotnet run --project CoffeeShop.Tests -c Release --no-build -- --task4-demo provider

# D: malformed commands, oversized line without LF, invalid UTF-8, healthy buyer
dotnet run --project CoffeeShop.Tests -c Release --no-build -- --task4-demo invalid

# E: server killed with client/provider connected; graceful stop and prompt cleanup
dotnet run --project CoffeeShop.Tests -c Release --no-build -- --task4-demo shutdown
```

Scenario A uses the actual `Environment.ProcessorCount` workers. It submits one 40-second order per worker, waits for STARTED logs, adds a separate client's queued order, and disconnects that owner. It checks a full stock refund and no STARTED/READY for the cancelled queue entry. Then another active owner's QUIT frees a worker and an unaffected queued order reaches READY. Test-only deterministic inventory ensures enough items on high-core-count machines; normal production stock initialization and worker count are unchanged.

Scenario B checks QUIT, FIN, TCP reset, and termination of the actual client executable. Controlled single-worker tests verify prompt interruption of an 18-second preparation, multiple outstanding cancellations, FIFO skipping, worker reuse, and a full new four-second coffee preparation after partial work is cancelled. Forced completion/cancellation boundary cases and thirty simultaneous races check terminal-state/refund invariants. A concurrent delivery/refund at maximum integer capacity verifies the headroom rule.

Scenario C resets the provider's socket while a buyer's order is preparing. The buyer still completes, stock remains deducted for that completed order, and a replacement provider immediately receives the current coffee=4 alert. Scenario D sends invalid input and verifies healthy orders still reach READY. Scenario E kills only its own test server, checks both actual console processes terminate within a bounded timeout without input, and also exercises graceful server cancellation.

Expected cancellation activity (values/endpoints/timestamps vary):

```text
  [19:20:01] CANCELLED     127.0.0.1:51001 | Order #12 | Queued | QUIT
  [19:20:01] RESTORED      127.0.0.1:51001 | Order #12 | coffee +2
  [19:20:01] DISCONNECTED  127.0.0.1:51001 | QUIT
```

Expected server-loss output in each application:

```text
  ! SERVER DISCONNECTED

  The connection to the server was lost.
  Client session ended.
```

The provider prints `Provider session ended.` instead. Normal QUIT still displays Goodbye and disconnects normally.

For a manual refund demonstration, run the normal server and two clients. Record MENU in client B, enter `ORDER coffee=3 tea=2` in client A, then immediately QUIT or close client A before READY. Client B's MENU shows the reserved quantities restored, adjusted for any independent purchases/deliveries. Do not expect a refund if READY/completion already won. To demonstrate server loss manually, leave a client and provider waiting for input and stop the server with Ctrl+C; both should print SERVER DISCONNECTED and exit without pressing Enter.

## Verification output when an older server locks Release files

Stop your old server before rebuilding its binaries. Alternatively, build the same **Release configuration** into an isolated output directory, then execute those assemblies directly:

```powershell
dotnet build CoffeeShop.sln -c Release -p:OutputPath=bin/Task4Verification/net8.0/
dotnet CoffeeShop.Tests/bin/Task4Verification/net8.0/CoffeeShop.Tests.dll
dotnet CoffeeShop.Tests/bin/Task4Verification/net8.0/CoffeeShop.Tests.dll --task4-demo invalid

# Separate terminals, using a free port such as 5001
dotnet CoffeeShop.Server/bin/Task4Verification/net8.0/CoffeeShop.Server.dll 5001
dotnet CoffeeShop.Client/bin/Task4Verification/net8.0/CoffeeShop.Client.dll 127.0.0.1 5001
dotnet CoffeeShop.Provider/bin/Task4Verification/net8.0/CoffeeShop.Provider.dll 127.0.0.1 5001
```

The full suite includes every prior regression test plus Task 4 tests. Runtime varies with processor count; allow roughly a minute on a typical multi-worker machine. There are no third-party test packages. Remaining limits are in-memory unbounded work/notification queues, a thread per session, platform-dependent TCP failure detection, and no durable persistence or automatic reconnection. **All four required laboratory tasks are implemented.**
