//go:build linux || darwin

package procobs

// Snapshot is the process table at one moment, by parent. A process that
// forked or exited since is not reflected: a caller proves its roots are the
// processes it means after taking the snapshot (Handle.Exited), and drops what
// it learned from a root that has gone.
type Snapshot struct {
	children map[int][]Member
}

// Below lists every process below root in the snapshot (children, their
// children, and so on), whatever process group or session they have moved to.
// A process whose parent had exited is no longer below root: it has been
// reparented. root itself is not listed.
func (s Snapshot) Below(root int) []Member {
	var out []Member
	visited := map[int]bool{root: true}
	queue := []int{root}
	for len(queue) > 0 {
		pid := queue[0]
		queue = queue[1:]
		for _, m := range s.children[pid] {
			if visited[m.PID] {
				continue
			}
			visited[m.PID] = true
			out = append(out, m)
			queue = append(queue, m.PID)
		}
	}
	return out
}
