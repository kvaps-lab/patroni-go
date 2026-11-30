// Package dcs defines the model of Patroni's cluster state as stored in a
// distributed configuration store (DCS): members, the leader lock, failover
// and switchover requests, synchronous replication state, cluster status and
// timeline history, together with the parsing rules Patroni applies when
// reading those keys.
//
// It also defines the Backend interface that every DCS implementation must
// provide and the Client, which implements on top of a Backend the behaviour
// Patroni's AbstractDCS shares between all backends: the cached cluster
// view, change detection for the /status and /failsafe keys, the leader lock
// lifecycle and the synchronous replication state.
//
// The behaviour is ported from Patroni (https://github.com/patroni/patroni),
// patroni/dcs/__init__.py and patroni/tags.py.
package dcs
