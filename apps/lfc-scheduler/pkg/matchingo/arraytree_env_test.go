package matchingo

import "os"

// LFC_ARRAY_TREE=1 runs the other tests of this package with array trees.
func init() {
	SetArrayTree(os.Getenv("LFC_ARRAY_TREE") == "1")
}
