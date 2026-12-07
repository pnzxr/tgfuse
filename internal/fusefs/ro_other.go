//go:build !darwin

package fusefs

func mountOpts(ro bool) []string {
	if ro {
		return []string{"ro"}
	}
	return nil
}
