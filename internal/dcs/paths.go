package dcs

import "strings"

// Paths holds the absolute key names of a single Patroni cluster in a
// tree-based DCS such as etcd. It is what Patroni's AbstractDCS computes in
// its *_path properties; backends that do not organize their data as a tree
// (e.g. the Kubernetes backend) simply do not use it.
type Paths struct {
	// Base is the cluster root, e.g. "/service/beta".
	Base         string
	Initialize   string
	Config       string
	Members      string
	Member       string
	Leader       string
	Failover     string
	History      string
	Status       string
	LeaderOptime string
	Sync         string
	Failsafe     string
}

// NewPaths computes the cluster paths from the DCS namespace, the cluster
// scope and this node's name, mirroring AbstractDCS.client_path(): an empty
// namespace defaults to "service" and runs of slashes are collapsed.
func NewPaths(namespace, scope, name string) Paths {
	if namespace == "" {
		namespace = "service"
	}
	base := collapseSlashes("/" + namespace + "/" + scope)
	join := func(parts ...string) string {
		return collapseSlashes(strings.Join(append([]string{base}, parts...), "/"))
	}
	return Paths{
		Base:         base,
		Initialize:   join("initialize"),
		Config:       join("config"),
		Members:      join("members"),
		Member:       join("members", name),
		Leader:       join("leader"),
		Failover:     join("failover"),
		History:      join("history"),
		Status:       join("status"),
		LeaderOptime: join("optime", "leader"),
		Sync:         join("sync"),
		Failsafe:     join("failsafe"),
	}
}

// collapseSlashes mirrors re.sub('/+', '/', s) used by Patroni's
// client_path().
func collapseSlashes(s string) string {
	if !strings.Contains(s, "//") {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	prevSlash := false
	for i := 0; i < len(s); i++ {
		if s[i] == '/' {
			if prevSlash {
				continue
			}
			prevSlash = true
		} else {
			prevSlash = false
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
