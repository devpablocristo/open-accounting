package pymesaccounting

import "github.com/HMB-research/open-accounting/internal/pymesaccounting/core"

type NormalizedPostingLine = core.NormalizedPostingLine
type NormalizedPosting = core.NormalizedPosting

func NormalizePostingCommand(command PostingCommand) (NormalizedPosting, error) {
	return core.NormalizePostingCommand(command)
}

func validPostingDigest(value string, required bool) bool {
	return core.ValidPostingDigest(value, required)
}
