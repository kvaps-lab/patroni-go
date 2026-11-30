// Package dcs defines the model of Patroni's cluster state as stored in a
// distributed configuration store (DCS): members, the leader lock, failover
// and switchover requests, synchronous replication state, cluster status and
// timeline history, together with the parsing rules Patroni applies when
// reading those keys.
//
// The behaviour is ported from Patroni (https://github.com/patroni/patroni),
// patroni/dcs/__init__.py and patroni/tags.py.
package dcs
