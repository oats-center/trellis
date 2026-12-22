---
title: "Listening to the outside world"
description: "Declare an application Event consumer with replay and retries."
---

# Consume events durably

Add the owning source package as a dependency, import its API, and select the
event in a `use` body. For durable processing, declare a `consumer` resource with
title, description, exact selected events, local concurrency, initial replay,
and retry policy. An ephemeral event listener is for lossy live-only reactions.

A delivery confirmation is an application Event. Health changes and Auth
notifications such as `Connections.Opened` have separate streams. Use the
authorized generated listener for live notifications. Application consumers
and outgoing HTTP Event deliveries cannot select these platform messages.
For current participant state, query Health after reconnecting.

If the publisher should keep no history and every listener can see every
update, consider a [Broadcast](/guides/write-a-service/publish-events#broadcast-disposable-readings).
Even an ephemeral Event listener still receives a publication that the Events
stream retains.

Register the generated Consumer handler during startup. Trellis owns its stream,
durable identity, proof verification, retry, progress acknowledgement, and scoped
DLQ. Concurrency is local per participant process, not a distributed cap.

Delivery and manual replay are at least once. Keep side effects idempotent or
commit an inbox marker with the side effect. Final failure is recorded by Events
before the original delivery is acknowledged; replay targets only this Consumer.
