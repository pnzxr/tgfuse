package fusefs

func mountOpts(ro bool) []string {
	if ro {
		return []string{"rdonly", "volname=tgfuse"}
	}
	return []string{"volname=tgfuse"}
}
