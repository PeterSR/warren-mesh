//go:build !unix

package artifact

// privateUmask does nothing here: the mode of a directory is not checked.
func privateUmask() {}
