---
"@kronos-ts/kronosdb": minor
---

An update to a subscription query reaches its subscriber whichever instance of the application emits it, and a completion likewise. Needs KronosDB 0.19 or later.

An application runs as several instances that all handle the same queries. The server asked one of them for a subscription's initial result and gave the subscription to that one alone, so `emitUpdate`, `completeSubscription` and `completeSubscriptionExceptionally` on any other instance found nothing to send to. The instance that projects an event is whichever owns the processor's segment, so with two instances roughly half of all updates were lost, and nothing failed: the subscriber's stream stayed open and silent.

The server now gives a subscription to every instance that handles its query. The client asks for this in its handshake (feature bit 1) and holds the subscriptions it is told of with the new `JoinSubscriptionQuery` frame, next to the ones it is asked to answer. An instance that starts later is given the subscriptions that are open, and a subscription goes on while any instance still handles its query; it used to end when the one instance that answered it went away. Two instances that emit the same update send it twice.

Against an older server nothing changes: it does not grant the feature, and only the instance it asked holds a subscription. `connection.native.current()?.welcome.sharedSubscriptionQueries` says which it is.

The vendored protocol codec is regenerated; its schema hash is `4519573f`.
