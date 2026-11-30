# patroni-go

Go port of Patroni, the PostgreSQL high-availability manager, with a Kubernetes Lease as the first DCS.

A Go port of [Patroni](https://github.com/patroni/patroni) (MIT).

Status: early work, not usable yet.

## Goal

Port Patroni (Python, MIT) to idiomatic Go as a single static binary that keeps a PostgreSQL cluster highly available: leader election, replica bootstrap and following, failover and switchover, a REST API compatible with Patroni's health endpoints (`/primary`, `/replica`, `/health`, `/patroni`), and `patronictl`-like commands. The first and, for a long time, only DCS is a Kubernetes `coordination.k8s.io/v1` Lease (the leader key) plus annotations or a ConfigMap for cluster state; etcd, Consul and ZooKeeper come much later, behind the same DCS interface. Work behaviour-first: before porting a piece of logic, write Go tests that pin down Patroni's observable behaviour for it (the state machine in `patroni/ha.py`, the scenarios in `features/*.feature`), against a fake DCS and a fake PostgreSQL controller, so the port can be checked without a real cluster or a running PostgreSQL. The upstream source at the pinned commit is available read-only next to the repository; read it to understand behaviour, then write Go, not transliterated Python.

This repository is developed by an autonomous coding agent, one step at a time and without human review. Its diary is [EVOLUTION.md](EVOLUTION.md).

## License

Apache-2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE).
