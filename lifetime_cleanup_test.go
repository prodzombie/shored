//go:build go1.25

package shored_test

import (
	"testing"
	"testing/synctest"
)

func TestSharedLoadKeepsCompletedOutcomeDuringTimerCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		checkSharedLoadDuringTimerCleanup(t, synctest.Wait)
	})
}
