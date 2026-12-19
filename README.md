# Cipple++

**English** · [简体中文](README.zh-CN.md)

Cipple++ is a distributed configuration service written in C++23. It includes a server, a command-line client, and a C++ SDK for publishing, reading, and subscribing to configuration values.

Each application key holds a single current value. Subscribers receive the current state when they connect and full values on subsequent updates. Rapid changes can be coalesced, so clients can catch up without replaying every revision.

## Features

- **Replicated writes** — Raft coordinates writes and deletions across server replicas.
- **Version checks** — Conditional writes prevent clients from overwriting newer changes.
- **Group delivery** — Clients can relay updates to other subscribers, reducing the number of direct server connections.

## Documentation

[C++ SDK example](examples/sdk/main.cpp) · [Build](doc/delivery.md) · [Operations](doc/operations.md) · [API behavior](doc/behavior.md) · [Architecture](doc/architecture.md)

The guides are in Simplified Chinese. Cipple++ uses plain TCP without built-in authentication. Deploy it on a trusted network.
