# Symfony Messenger transport reference

The adapter uses Symfony's `messenger:consume` command and normal handler and retry configuration. See [Configure and run Messenger](messenger-setup.md) for installation and examples.

## Registration

The package requires PHP `^8.5` and Symfony `^8.0`. Enable `Ineersa\SqliteQueue\SqliteQueueBundle` in a FrameworkBundle application. Symfony Flex enables this `symfony-bundle` package automatically; applications without Flex register the bundle in `config/bundles.php`.

The bundle registers the transport factory and `sqlite-queue:broker` command. The standalone command is `vendor/bin/sqlite-queue broker`. Neither a transport nor a consumer starts the broker.

## Transport configuration

| Setting | Meaning |
| --- | --- |
| DSN | `sqlite-queue://<queue>`. The authority is a case-sensitive queue name, not a Messenger transport name. |
| `endpoint` | Required absolute Unix socket path, supplied in options or as a URL-encoded query value. |
| `timeout` | Positive finite communication timeout in seconds, default `10`. It does not change reservation expiry. |
| Precedence | Explicit options override DSN query values. |

Credentials, ports, fragments, nonempty URL paths, and unknown options are rejected. Messenger's `transport_name` metadata is accepted. Queue names follow the [queue-name rules](queue-engine.md#opening-and-ownership).

In the [configuration example](examples/messenger.yaml), `email` and `reports` are Messenger aliases. Their DSNs select the broker queues `emails` and `reports` on the same socket.

Transport construction validates configuration without connecting. Container boot, transport resolution, and `messenger:setup-transports` do not require a live broker. The adapter does not implement transport setup; the broker creates its schema on startup. Actual sends, receives, and waits require the broker.

The adapter opens separate socket connections for queue operations and notification waits. Cancelling a wait does not close the connection needed to acknowledge messages during the worker's final batch flush. Both sockets use the same broker and SQLite storage.

For direct PHP construction, `Transport` requires distinct operation and notification `BrokerConnection` owners and the absolute broker endpoint path. Each owner receives a closure that accepts Amp `Cancellation` and returns a fresh `Client`. `TransportFactory` supplies these dependencies for normal Messenger use.

`Transport::close()` releases both sockets without opening replacements. A closed transport reconnects lazily on its next ordinary operation, matching Symfony's AMQP and Redis transports; this supports reusing the same service after Symfony 8.2 closes receivers when a worker run ends. Repeated close calls are safe. Each old connection owner remains permanently closed: cancellation of an in-flight acquisition also closes any late-returned client, without replacing a newer connection. Failed acquisitions or operations are not automatically retried or replayed; explicit `close()` starts a new lifetime for subsequent use. Heartbeats never acquire connections: a heartbeat without an established operations client does nothing and acquires nothing.

Receipts claimed before close remain bound to the old broker session. They cannot be acknowledged or rejected on the new connection, even through the same transport instance. Unsettled messages remain subject to normal visibility expiry; closing and reconnecting neither transfers a reservation nor confirms an unknown write outcome.

## Serialization and settlement

The configured Messenger serializer handles envelopes. The broker stores opaque bytes and never deserializes application objects. The adapter encodes serializer headers as JSON string values. Headers must be valid UTF-8; NUL characters are preserved.

The example uses Messenger's `PhpSerializer`. Use it only with trusted messages. Configure another Messenger serializer if required by your application.

Received envelopes carry Symfony's `TransportMessageIdStamp` and the adapter's non-sendable `DeliveryReceiptStamp`. The receipt stamp identifies the delivery and the transport that received it. ACK and reject require that transport and receipt. Resending removes both delivery-specific stamps before serialization.

`get()` returns at most one message and does not wait. ACK deletes the delivery. Reject also deletes it, without rescheduling. Messenger owns retry publication and backoff. `DelayStamp` retains integer milliseconds, including subsecond delays.

## Idle waits

A native consumer uses broker notifications when `--sleep` is omitted or zero and all selected receivers are sqlite-queue transports with the same configured endpoint. One distinct queue uses WAIT; **2 through 16** distinct queues use WAIT_ANY. Queue aliases are deduplicated. Each idle wait lasts at most **1,000 milliseconds**, shortened by the native time limit. A readiness reply means try receiving again; it does not reserve a message or change Messenger's receive priority.

The adapter reads the receiver set from the started worker's metadata, after native selection. `--all`, regex expansion, exclusions, and interactive selection participate when the installed Symfony version supports them. Symfony 8.0's literal names and Symfony 8.1's expanded names follow their native behavior.

Selected transports keep their own operation connections for settlement. A group shares the first selected transport's separate notification connection. Cancelling that wait leaves operation connections available for final batch ACKs.

Consumers with no sqlite-queue receivers keep their native sleep options and idle listeners unchanged. The adapter activates only after the stock command resolves a selected sqlite-queue receiver, before the worker captures its sleep option.

Explicit positive sleep, such as `--sleep=0.5`, retains native polling. Selections containing sqlite-queue use a bounded Clock sleep fallback if they mix transport types, use different configured endpoints, or name more than 16 queues. The fallback uses the same 1,000-millisecond budget, shortened by the native time limit, so these selections cannot busy-poll with omitted or zero `--sleep`. Cross-broker notification waiting is not implemented. Older brokers reject WAIT_ANY explicitly; there is no automatic polling downgrade.

Console stop signals cancel an active notification wait. `SIGALRM` remains under native handling. Other idle stop listeners may take up to one additional 1,000-millisecond wait before the worker exits. Message, memory, and time limits remain Messenger's responsibility.

The public client WAIT limit is **30,000 milliseconds**. This is separate from the adapter's 1,000-millisecond idle wait and the **10-second** default communication timeout. A WAIT exchange adds the requested wait duration to the communication allowance.

Batch flush timing differs by Symfony version. Symfony 8.0 uses the idle sleep threshold; Symfony 8.1 can flush on its first idle iteration with zero sleep. Both versions force pending batches to flush during native shutdown.

## Redelivery timeout

Both broker commands accept `--redeliver-timeout` in positive integer **seconds**, default **60**. The bundle setting is `sqlite_queue.redeliver_timeout`. An explicit CLI value overrides the bundle setting. The standalone command does not load bundle configuration.

The PHP engine and `BrokerFactory::visibilityTimeout` use **milliseconds**, default **60,000**. Transport `options.timeout` remains a separate communication setting.

Without keepalive, choose a reservation duration that covers your handler, including deferred batch processing. After expiry, another worker can reclaim the message and the original ACK fails, even if no worker has reclaimed it yet.

## Keep long-running handlers alive

Enable Symfony's native keepalive for consumers whose handlers can outlive one reservation:

```sh
	php bin/console messenger:consume email reports --keepalive
```

The stock keepalive interval is **5 seconds**. Use `--keepalive=15` for a 15-second interval. Choose an interval comfortably shorter than the broker's reservation duration, which remains **60 seconds** by default. Native scheduling requires `pcntl` signal support.

The consumer initiates each renewal. The broker validates the existing receipt, connection owner, epoch, token and unexpired reservation, then commits an extended deadline without changing the receipt. Renewals never shorten a lease. The transport uses the same operations connection that received the message, never its notification connection. ACK, reject and close end pending renewal work.

A handler can run for 30 minutes, 24 hours or longer while renewals succeed. There is no cumulative processing cap. `--keepalive` does not enforce or extend a handler execution budget; the application owns that budget. Each renewal remains a bounded communication exchange, separate from storage-operation deadlines and reservation expiry.

Symfony invokes keepalive from `SIGALRM`. For that call only, the client performs bounded native socket I/O without switching fibers. If a signal interrupts an exchange or deferred drain, it coalesces one pending renewal per active receipt. After the exchange finishes, the client drains a fixed snapshot of pending renewals. Ticks arriving during that drain remain queued for a later exchange or keepalive tick; they cannot keep the current caller draining indefinitely. A deferred renewal failure does not erase an already confirmed send or settlement. It surfaces on the next transport operation or close, with its original exception preserved.

An expired or reclaimed reservation cannot be revived. A broker restart or replacement connection also loses receipt ownership. A failed renewal can leave its outcome unknown; the transport does not reconnect or replay it. Symfony reports keepalive failures, but a failed heartbeat does not itself terminate a running handler. Decide how your application stops work after losing ownership.

Make external effects idempotent. A disconnected consumer can continue processing after its lease expires while another worker claims the message. Renewal and receipt fencing do not guarantee exactly-once effects.

## Failures and recovery

Broker and protocol failures become Symfony `TransportException`. A mutation may have committed before its confirmation was lost. The adapter does not reconnect or replay automatically, including after an initial connection failure. Restart the worker or construct a new transport after handling the uncertain outcome. A new connection cannot settle old receipts.

Configure a failure transport through Messenger as usual. Applications using a Doctrine failure queue must install its dependencies. Use native `messenger:failed:show` and `messenger:failed:retry` for inspection and recovery; the broker adapter does not add a separate failure workflow.

Decode failure differs by Symfony version:

- On Symfony 8.0, the adapter rejects the committed claim and throws `MessageDecodingFailedException`.
- On Symfony 8.1 and later, it returns a failure envelope through `MessageDecodingFailedException::wrap()` for Messenger to handle.

Malformed stored headers remain available as opaque bytes under `Transport::RAW_HEADERS_HEADER`.
