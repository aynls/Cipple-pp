English · [简体中文](README.zh-CN.md)

# Cipple++

*Publish once. Keep services in sync.*

Cipple++ is a distributed configuration service written in C++23. Publish configuration from the command line or your application, then subscribe to individual keys with the C++ SDK. Cipple++ replicates writes across servers and delivers the latest value to each subscriber.

**Raft replication · Linearizable reads · Resumable subscriptions · Client-side relays**

![Cipple++ — Distributed configuration for C++](doc/assets/banner.svg)

## A write you can verify

A successful write means a majority of replicas have agreed on the change and the leader has applied it. If a server loses contact with the majority, it can no longer confirm new writes on its own.

Use `GET` to check the committed value. Reads are linearizable within a shard and add no entries to the Raft log. Pass the revision you read with your next write to avoid overwriting a concurrent edit.

## Catch up in one update

A subscription starts with the current value or an explicit indication that the key is absent. Each update carries the complete value. If several changes arrive while a subscriber is busy, Cipple++ can combine them into a single delivery.

The SDK remembers the last revision your application accepted. When the connection returns, it checks that revision with a replica. Unchanged values stay off the wire, and a changed key can catch up without replaying intermediate versions.

## Share the work of delivery

Clients subscribe directly by default. With relays enabled, a group of clients watching the same key can share one upstream subscription. The relay caches the value and forwards updates to its peers. If it goes offline, members can rejoin through a server or fall back to a direct connection.

In a local test with **1,000 subscribers**, the median time from submitting a 4 KiB update to the last subscriber decoding it was **59.27 ms**. The slowest update took 1.32 s. The test ran three replicas and all clients on one Windows 11 host with relays enabled. Each of the 10 updates started after the previous delivery completed and the system had been idle for three seconds.

## Documentation

[SDK example](examples/sdk/main.cpp) · [Build](doc/delivery.md) · [Operations](doc/operations.md) · [API and protocol](doc/behavior.md) · [Architecture](doc/architecture.md)

The guides are in Simplified Chinese. Cipple++ uses plain TCP without built-in authentication. Deploy it on a trusted network.
