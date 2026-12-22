---
title: "Publishing your own events"
description: "Declare and publish an Orders Shipped event for downstream services."
---

# Publish events

Declare the payload model and event on the owned API:

```trellis
model OrderShippedEvent { orderId: string; }

api orders@v1 {
  // ...
  event Shipped { payload OrderShippedEvent; }
  roles {
    // ...
    role watchShipments {
      title "Watch shipments";
      description "Be told when orders ship.";
      grants "The subscriber learns which orders shipped.";
      allows { subscribe event Shipped; }
    }
  }
}
```

The generated service facade exposes the typed publisher. Subject derivation and permission requirements remain protocol-owned.

Subscribers require a role that allows `subscribe event Shipped`. After
regeneration, publish with `service.publishShipped({ orderId })` and
handle its `Result`. This sends an event now; it does not promise that a remote
handler has completed. Trellis adds signed event metadata at publish time, so
the application supplies only its declared payload.

When shipment persistence and event enqueue must be atomic, prepare the event
and enqueue it in the same SQL transaction using the outbox adapter. Publish the
committed outbox through its dispatcher. Publishing before committing the
shipment risks an event for data that was rolled back; publishing afterward
without an outbox risks losing the event on a crash.

## Broadcast disposable readings

A depot wallboard needs each truck's current position. If it misses a
reading, the next one can replace it. A missed shipment notice could leave
an order open forever. Use a Broadcast for the positions and an Event for
the shipment.

Each Rust or TypeScript listener can queue 64 waiting readings or 8 MiB of
signed data, whichever fills first. When a reading will not fit, the listener
drops that incoming reading, keeps the queued readings in order and logs a
rate-limited warning. The publisher and other listeners continue independently.
The listener checks the signature and proof lifetime when it takes a reading
from the queue. After a long pause, it skips readings whose proofs have expired.
A reading already being handled and the underlying network buffers are separate.

Keep the callback fast. A wallboard can update a bounded set of positions and
draw them on its own schedule. A dropped position can be the last update from
a parked truck. Use Live when the producer must slow down for a display or
when the final snapshot matters.

```trellis
model Reading { vehicle: string; location: string; }

api fleet@v1 {
  title "Fleet";
  description "Current truck positions.";
  broadcast Position { payload Reading; }
  roles {
    role reporter {
      title "Report positions";
      description "Send positions to the depot.";
      grants "Publish truck positions.";
      allows { publish broadcast Position; }
    }
    role viewer {
      title "View the fleet";
      description "Show all trucks at this depot.";
      grants "Receive every current truck position update.";
      allows { subscribe broadcast Position; }
    }
  }
}

service Tracker { use fleet { required role reporter; } }
service Wallboard { use fleet { required role viewer; } }
```

After generation, start the listener on the wallboard service. Retain the
most recent useful reading per vehicle in your application.

```ts
await wallboard
  .onPosition(({ event }) => {
    positions.set(event.vehicle, event.location);
  })
  .orThrow();
```

On the tracker service, publish once for all the wallboards.

```ts
await tracker.publishPosition({ vehicle: "12", location: "Bay 3" }).orThrow();
```

In Rust, use the generated API client's `subscribe_position().await?` stream
and `publish_position(&reading).await?` on the corresponding services.

Each listener verifies the signer and drops repeated or older sequences from
the same publisher runtime. A publish succeeds when the local transport accepts
the signed frame. There is no delivery receipt, retained history or initial
snapshot. A wallboard that joins after a truck has parked may need to fetch
the initial positions separately. If a driver can only see one route or a
slow listener needs to pause its own producer, use a [Live observation](/guides/write-a-service/live).
