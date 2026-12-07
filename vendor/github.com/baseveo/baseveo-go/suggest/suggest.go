// Package suggest finds the known name a mistyped one was most likely meant to be, so that
// error messages can say "did you mean ...".
package suggest

import (
	"slices"
	"strings"
)

// Closest returns the candidate nearest to name, or "" when none is close enough to be a likely
// typo. Case is ignored, a swap of two neighbouring letters counts as one edit, and ties go to
// the candidate first in alphabetical order so the answer never depends on catalog order.
func Closest(name string, candidates []string) string {
	wanted := []rune(strings.ToLower(name))
	limit := allowedEdits(len(wanted))
	best, bestDistance := "", limit+1
	for _, candidate := range slices.Sorted(slices.Values(candidates)) {
		if candidate == name {
			continue
		}
		distance := editDistance(wanted, []rune(strings.ToLower(candidate)))
		if distance < bestDistance {
			best, bestDistance = candidate, distance
		}
	}
	return best
}

// allowedEdits keeps suggestions plausible: short names differ from every other short name by
// a few letters, so they get fewer edits.
func allowedEdits(length int) int {
	switch {
	case length <= 4:
		return 1
	case length <= 8:
		return 2
	default:
		return 3
	}
}

// editDistance is the optimal string alignment distance: insertions, deletions, substitutions
// and swaps of two adjacent letters each cost one.
func editDistance(first, second []rune) int {
	previousPrevious := make([]int, len(second)+1)
	previous := make([]int, len(second)+1)
	current := make([]int, len(second)+1)
	for index := range previous {
		previous[index] = index
	}
	for row := 1; row <= len(first); row++ {
		current[0] = row
		for column := 1; column <= len(second); column++ {
			cost := 1
			if first[row-1] == second[column-1] {
				cost = 0
			}
			current[column] = min(previous[column]+1, current[column-1]+1, previous[column-1]+cost)
			if row > 1 && column > 1 && first[row-1] == second[column-2] && first[row-2] == second[column-1] {
				current[column] = min(current[column], previousPrevious[column-2]+1)
			}
		}
		previousPrevious, previous, current = previous, current, previousPrevious
	}
	return previous[len(second)]
}
