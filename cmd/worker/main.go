// Command worker is the single load-generating binary. It registers every
// scenario and lets the SCENARIO env var pick the one to run, so one image
// serves all load profiles.
//
// To test your own platform, add your scenario package to the list below.
package main

import (
	"loadharness/pkg/harness"
	"loadharness/scenarios/duel"
	"loadharness/scenarios/fast"
	"loadharness/scenarios/solo"
	"loadharness/scenarios/tournament"
)

func main() {
	harness.Register(solo.New())
	harness.Register(fast.New())
	harness.Register(duel.New())
	harness.Register(tournament.New())

	harness.Run()
}
