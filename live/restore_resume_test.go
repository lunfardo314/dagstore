package live

import "testing"

// After a restart the branch list fetch resumes from the trailing check, not from where the fetch
// at the previous start ended: branch_list_next is written only by that fetch, so after a long run
// it lies far behind, and listing everything since it again delays sealing (updateCanonical waits
// for the fetch) by about a minute per 2,000 slots of uptime.
func TestRestoreResumesBranchListAtCheck(t *testing.T) {
	for _, c := range []struct {
		name          string
		next, checked int64 // meta values; 0 = not written
		want          uint32
	}{
		{"behind the trailing check", 463831, 481400, 481400},
		{"ahead of the trailing check", 481500, 481400, 481500},
		{"equal", 481400, 481400, 481400},
		{"no trailing check yet", 463831, 0, 463831},
		{"check without a fetch position", 0, 481400, 481400},
		{"fresh database", 0, 0, 0}, // 0 = start at the feeders' oldest slot (startBranchFetch)
	} {
		t.Run(c.name, func(t *testing.T) {
			n := newForkNode(t, "restore").n
			if c.next > 0 {
				must(t, n.setMeta("branch_list_next", c.next))
			}
			if c.checked > 0 {
				must(t, n.setMeta("branch_list_checked", c.checked))
			}
			n.branchFetch = branchFetch{}
			must(t, n.restore())
			if got := n.branchFetch.next; got != c.want {
				t.Errorf("fetch resumes at %d, want %d", got, c.want)
			}
			if got := n.branchFetch.checked; got != uint32(c.checked) {
				t.Errorf("trailing check at %d, want %d (unchanged)", got, c.checked)
			}
		})
	}
}
