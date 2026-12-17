package main

import (
	"flag"
	"fmt"
	"log"

	mtg "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/matchingo"
	shr "gitlab.mpi-sws.org/osnet/laissezcloud/laissezcloud/apps/lfc-scheduler/pkg/shared"
)

var (
	arrayTree    = flag.Bool("arrayTree", false, "keep the order books of a tree in one array; needs -scaleTest")
	arrayWorkers = flag.Int("arrayWorkers", 1, "goroutines that update the array of one request; needs -arrayTree")
)

// useArrayTrees applies -arrayTree and -arrayWorkers to the trees in shr.ObByType.
func useArrayTrees(scaleTest bool) {
	if *arrayTree && !scaleTest {
		log.Fatal("-arrayTree is for the scalability test only and needs -scaleTest")
	}
	if *arrayWorkers > 1 && !*arrayTree {
		log.Fatal("-arrayWorkers needs -arrayTree")
	}
	fmt.Println("array trees:", mtg.SetArrayTree(*arrayTree))
	fmt.Println("array workers:", mtg.SetArrayWorkers(*arrayWorkers))
	for _, ob := range shr.ObByType {
		ob.BuildArrayTree()
	}
}
