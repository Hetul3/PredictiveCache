package core

import "testing"

func TestCacheKeyArgumentEncodingCannotCollideThroughDelimiters(t *testing.T) {
	oneArgument := NewCacheKey(7, []ArgValue{
		{Position: 0, Name: "a", Type: "string", Value: "x|1:b:string=y"},
	})
	twoArguments := NewCacheKey(7, []ArgValue{
		{Position: 0, Name: "a", Type: "string", Value: "x"},
		{Position: 1, Name: "b", Type: "string", Value: "y"},
	})

	if oneArgument == twoArguments {
		t.Fatalf("distinct argument lists produced the same cache key: %q", oneArgument.ArgKey)
	}
}
