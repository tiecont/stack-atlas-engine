//go:build !linux || (!amd64 && !arm64)

package isolation

func installChildSeccompFilter() error {
	return nil
}
