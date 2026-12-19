# do-sync-engine

A sync engine that keeps subscribed query listeners consistent with state changes driven by mutations.

## Language

**Query**:
A named, synchronous read operation declaring the tables it depends on.
_Avoid_: Selector, view, endpoint

**Mutation**:
A named, synchronous write operation declaring the tables it modifies.
_Avoid_: Command, action, write handler

**Table**:
A logical data collection name shared between queries and mutations to determine invalidation overlap.
_Avoid_: Entity, collection, channel

**Topic**:
A query name paired with its input parameters, identified structurally rather than by object reference.
_Avoid_: Query key, channel, subscription key

**Listener**:
A callback notified with fresh query results when a subscribed topic changes.
_Avoid_: Observer, subscriber, handler

**Event**:
A snapshot pairing a topic with its latest query result delivered to a listener.
_Avoid_: Message, payload, notification

**Subscription**:
An active registration binding one listener to one topic, delivering an initial snapshot and deduplicated updates until canceled.
_Avoid_: Binding, watch, stream

**Sync**:
The act of executing a mutation and delivering fresh results to every active subscription whose query depends on a modified table.
_Avoid_: Refresh, broadcast, dispatch

**Transport**:
A channel connecting a client to a sync engine to relay topic subscriptions, mutations, events, and errors.
_Avoid_: Socket, RPC client, bridge
