package main

import (
	"os"

	mtg "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/matchingo"
)

// LFC_ARRAY_TREE=1 runs these tests with array trees.
func init() {
	mtg.SetArrayTree(os.Getenv("LFC_ARRAY_TREE") == "1")
}
