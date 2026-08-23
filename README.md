# High-Performance Distributed Systems & Cloud Infrastructure

[![Domain](https://img.shields.io/badge/Domain-Distributed%20Systems%20/%20Cloud%20Infra-blue.svg)]()
[![Target Role](https://img.shields.io/badge/Role-Distributed%20Systems%20Engineer%20/%20Cloud%20Platform%20Architect-green.svg)]()
[![Status](https://img.shields.io/badge/Status-Production%20Hardened-brightgreen.svg)]()

> **Part of the Tier-1 AI & Core Computer Science Engineering Blueprint Series.**

---

## 🎯 Executive Overview & Scope
This repository houses the complete engineering blueprints, product requirements, architectural specifications, and implementation roadmap for **High-Performance Distributed Systems & Cloud Infrastructure**. 

Designed specifically for **Distributed Systems Engineer / Cloud Platform Architect** positions at hyperscale infrastructure teams, cloud providers, and high-frequency trading platforms, these specifications emphasize hard technical rigor, zero-allocation hot paths, consensus-level correctness under partitions, and 2024–2026 SOTA literature compliance.

---

## 📚 Core SOTA Literature & Theoretical Foundations
- **In Search of an Understandable Consensus Algorithm (Raft)** (Ongaro & Ousterhout, Stanford USENIX ATC 2014) - [Spec ID: `ATC-14`]
- **Kafka: A Distributed Messaging System for Log Processing** (Kreps et al., LinkedIn NetDB 2011) - [Spec ID: `NetDB-11`]
- **Concurrency Control and Recovery in Database Systems** (Bernstein, Hadzilacos & Goodman) - [Spec ID: `BHG-83`]
- **Dynamo: Amazon's Highly Available Key-value Store** (DeCandia et al., SOSP 2007) / **SWIM** (Das et al., DSN 2002) - [Spec ID: `SOSP-07`]
- **Google Spanner: Globally-Distributed Database** (Corbett et al., Google OSDI 2012) - [Spec ID: `OSDI-12`]
- **Envoy: A High-Performance Edge/Middle/Service Proxy** (Klein et al., ACM Queue 2017) - [Spec ID: `ACM-17`]

### Frontier Successors (2024–2026)
- **KRaft** — Apache Kafka's Raft-based controller (production-ready since 3.3 in 2022; **ZooKeeper fully removed in Kafka 4.0, March 2025** — KRaft is now the only mode; current release line 4.3.x); **Redpanda** — C++ Kafka-protocol rewrite replacing ISR with Raft ([redpanda-data/redpanda](https://github.com/redpanda-data/redpanda)); **AutoMQ** — S3Stream shared-storage architecture with stateless brokers on cloud object storage; **WarpStream** — agent-based shared-nothing Kafka protocol written directly to object storage (acquired by Confluent, Sept 2024); **Queues for Kafka** (KIP-932 share groups, GA in Kafka 4.2 Feb 2026) adds per-record acknowledgement queue semantics on top of the log
- **Durable execution engines**: **Temporal** ([temporalio/temporal](https://github.com/temporalio/temporal)) and **Restate** (1.0 GA June 2024) absorb the saga pattern — compensations are guaranteed to execute even after worker failures, scaling beyond 2PC; agentic-AI workflow orchestration became the 2025–2026 adoption driver (Temporal raised $146M at a $1.72B valuation, March 2025)
- **Service mesh, sidecar-less era**: Istio **ambient mesh** (ztunnel per-node L4 + waypoint L7 proxies, GA in Istio 1.24, Nov 2024); **Cilium** eBPF kernel-native mesh ([cilium/cilium](https://github.com/cilium/cilium)); Kubernetes **Gateway API v1.4** experimental Mesh resource (released Oct 2025) with **Envoy Gateway**
- **Consensus engineering practice**: Multi-Raft sharding (TiKV [tikv/raft-rs](https://github.com/tikv/raft-rs), CockroachDB) and Jepsen-style deterministic simulation testing (TigerBeetle VOPR methodology)

---

## 🛠️ Recommended Production Tech Stack
- **Core Languages & Runtimes**: `Rust 1.85+ (2024 edition), Tokio, Go 1.24+, gRPC, Protobuf, RocksDB, tikv/raft-rs, hashicorp/memberlist, Linux io_uring, OpenTelemetry, Docker`

---

## 📁 Engineering Documentation Suite
This domain directory contains 8 specialized, production-grade engineering blueprints:

1. 📖 **[`PROJECT_BIBLE.md`](PROJECT_BIBLE.md)**: Theoretical foundations, mathematical formulas, hardware constraints, and domain axioms.
2. 📋 **[`PRD.md`](PRD.md)**: Product requirements document, user personas, functional specs, edge cases, and performance SLOs.
3. 🏗️ **[`ARCHITECTURE.md`](ARCHITECTURE.md)**: System diagrams, data flow pipelines, threading/concurrency models, and interface contracts.
4. 📏 **[`RULES.md`](RULES.md)**: Coding standards, memory safety invariants, zero-allocation rules, and CI/CD quality gates.
5. 🧠 **[`MEMORY.md`](MEMORY.md)**: Domain context, literature findings, anti-patterns to avoid, and benchmark baselines.
6. 📝 **[`TASKS.md`](TASKS.md)**: Step-by-step implementation checklist across 3 phases (MVP -> Hardening -> SOTA Release).
7. ⚖️ **[`DECISIONS.md`](DECISIONS.md)**: Architecture Decision Records (ADRs) explaining technical trade-offs and framework choices.
8. 📂 **[`07_distributed_systems_projects.md`](07_distributed_systems_projects.md)**: Full catalog of 75 specialized project specifications for this domain.

---

## 🚀 Quickstart & Verification
```bash
# Verify schema and integrity of all projects in this domain
python ../../verify_catalog.py

# Query projects within this domain
python ../../query_catalog.py --domain "07_distributed_systems_cloud_infra" --verdict "Must Build"
```
