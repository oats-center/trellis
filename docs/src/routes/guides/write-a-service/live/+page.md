---
title: "Use a live observation for filtered live views"
description: "Expose caller-filtered live views instead of forwarding broad service events to browsers."
---

# Declare live observations

Live observations provide caller-filtered live views.

Opening an observation reserves capacity. The SDK subscribes for that opening
and receives a signed offer and delivery challenge in the first round trip.
When the application reads, the SDK answers the verified challenge in a second
round trip. The service starts the producer only after verifying the answer.
A dashboard that switches views before reading can close the unused observation
without starting a producer. Read or close the handle within 15 seconds of
opening. Upgrade the server, providers and consumers together, including
Operation watchers, because the delivery subject includes the opening ID.

```trellis
model OrdersWatchInput { customerId: string; }
model OrdersWatchEvent { orderId: string; status: string; }

api orders@v1 {
  // ...
  live Watch { input OrdersWatchInput; event OrdersWatchEvent; }
  roles {
    // ...
    role watch {
      title "Watch orders";
      description "Follow a customer's orders as they change.";
      grants "The caller sees order status changes for the customers it asks about.";
      allows { live Watch; }
    }
  }
}
```

Generate the SDK and implement the generated live registration in the service.

Register `service.handleWatch`
before starting the service. Its handler returns an async iterable of typed
events and observes `signal` for cancellation. Release upstream subscriptions
in `finally` when iteration ends or the caller cancels.

The caller requires `orders.watch` in its `use orders { ... }` block and calls
the generated `watch` method with its filter input and an `AbortSignal`. Consume the
returned iterable and abort when the view or task no longer needs it. Use durable
events for replay and State for snapshots.

When an order query finishes, the SDK verifies the signed end of the observation
and hands the application all remaining readings. The application can display
the finished result while the SDK waits for the provider to confirm cleanup.
If you need that confirmation, call `close()` after iteration and inspect the
receipt. A missing reply leaves cleanup unconfirmed. It does not invalidate a
completed result.

Use one live test that receives a frame and then cancels. Assert that the
provider stops or iteration ends; fixed sleeps and internal frame counters do
not prove the lifecycle boundary.
