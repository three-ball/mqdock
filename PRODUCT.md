# Product

<!-- impeccable:product-schema 1 -->

## Platform

web

## Stack
React + TypeScript + Vite + TanStack Query/Router, embedded in a Go binary (docs/requirements.md, M3). The owner writes the React code himself to learn; design is delivered as a clickable static HTML/CSS/JS mockup for approval first.

## Users
Backend and platform engineers in a small team who share one instance. They are debugging an event-driven pipeline: a message left a device or service and they need to see whether, where and when it arrived. Roles: viewer (read), editor (publish, run flows), admin (connections, users, audit).

## Product Purpose
One self-hosted web client for MQTT/EMQX, Kafka and Redis, replacing MQTTX + a Kafka UI + redis-cli used side by side. Success: the engineer follows one message across brokers on one screen instead of comparing timestamps between three tools.

## Positioning
Live sources from different brokers sit side by side in one team-shared web client, with roles, audit and server-enforced publish allowlists. Cross-broker flow tests are an extension of the client, not the centre.

## Operating Context
Runs in Docker next to the brokers. Most frequent task: watch several sources (MQTT topic, Kafka topic, Redis channel) at once and follow a message between them; then publish a test message, then save the path as a flow.

## Capabilities and Constraints
- Full rules: docs/requirements.md (D1–D12), docs/hld.md.
- Up to 5 live subscriptions per user, 5,000 buffered messages per tail, payload view up to 1 MiB. Dropped messages are reported.
- Kafka reads never create a consumer group or commit offsets. No topic, ACL or delete operations anywhere.
- Connections are read-only or read-write; publish only to allowlisted topics; every publish is audited (hash and size, never payload).
- Connections from file are read-only in the UI; secrets are write-only.
- UI language: English. Desktop only.
- v1 screens: sign in, workspace, publish, templates, flows and runs, connections, users, audit.
- Not in v1: scheduled flows, alerts, Redis Streams, Protobuf decoding (v0.5).

## Brand Commitments
Name: mqdock, always lowercase. No logo yet.

## Evidence on Hand
No users, benchmarks, screenshots or logo exist. Mockup data is synthetic and must not use real company, customer or device data.

## Product Principles
1. Following one message across brokers beats browsing one broker deeply.
2. It is always obvious which connection you are on and whether you can write to it.
3. Leave no trace on shared brokers.
4. Say plainly what was dropped, blocked or not received.
