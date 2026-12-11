//go:build !test
// +build !test

package ship

import "time"

// Production timer values
func getHelloInitTimeout() time.Duration {
	return tHelloInit
}

func getHelloIncTimeout() time.Duration {
	return tHelloInc
}

func getCmiTimeout() time.Duration {
	return cmiTimeout
}

func getAccessMethodsTimeout() time.Duration {
	return accessMethodsTimeout
}
