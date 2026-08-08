package core

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

const (
	postingAmountPrecision = int32(28)
	postingAmountScale     = int32(8)
	exchangeRatePrecision  = int32(18)
	exchangeRateScale      = int32(10)
)

var maximumPostingAmount = decimal.New(1, postingAmountPrecision-postingAmountScale)

var unsignedPostingDecimal = regexp.MustCompile(`^(0|[1-9][0-9]*)(\.[0-9]+)?$`)

type NormalizedPostingLine struct {
	Debit        decimal.Decimal
	Credit       decimal.Decimal
	Currency     string
	ExchangeRate decimal.Decimal
	BaseDebit    decimal.Decimal
	BaseCredit   decimal.Decimal
}

type NormalizedPosting struct {
	Currency     string
	ExchangeRate decimal.Decimal
	Lines        []NormalizedPostingLine
}

func NormalizePostingCommand(command PostingCommand) (NormalizedPosting, error) {
	if err := validatePostingMetadata(command); err != nil {
		return NormalizedPosting{}, err
	}

	currency := strings.ToUpper(strings.TrimSpace(command.Lines[0].Currency))
	if !supportedPostingCurrency(currency) {
		return NormalizedPosting{}, errors.New("VALIDATION_ERROR")
	}
	rate, err := normalizePostingExchangeRate(currency, command.ExchangeRate)
	if err != nil {
		return NormalizedPosting{}, err
	}

	totalDebit := decimal.Zero
	totalCredit := decimal.Zero
	totalBaseDebit := decimal.Zero
	totalBaseCredit := decimal.Zero
	result := NormalizedPosting{
		Currency:     currency,
		ExchangeRate: rate,
		Lines:        make([]NormalizedPostingLine, 0, len(command.Lines)),
	}

	for index, line := range command.Lines {
		if line.OpenItem && strings.TrimSpace(line.PartyRef) == "" {
			return NormalizedPosting{}, fmt.Errorf(
				"VALIDATION_ERROR: party_ref at line %d is required for an open item",
				index+1,
			)
		}
		lineCurrency := strings.ToUpper(strings.TrimSpace(line.Currency))
		if lineCurrency != currency {
			return NormalizedPosting{}, fmt.Errorf(
				"VALIDATION_ERROR: mixed currency at line %d",
				index+1,
			)
		}
		debit, err := parseExactPostingDecimal(
			line.Debit,
			postingAmountPrecision,
			postingAmountScale,
			true,
		)
		if err != nil {
			return NormalizedPosting{}, fmt.Errorf(
				"VALIDATION_ERROR: debit at line %d: %w",
				index+1,
				err,
			)
		}
		credit, err := parseExactPostingDecimal(
			line.Credit,
			postingAmountPrecision,
			postingAmountScale,
			true,
		)
		if err != nil {
			return NormalizedPosting{}, fmt.Errorf(
				"VALIDATION_ERROR: credit at line %d: %w",
				index+1,
				err,
			)
		}
		if (debit.IsZero() && credit.IsZero()) ||
			(debit.GreaterThan(decimal.Zero) && credit.GreaterThan(decimal.Zero)) {
			return NormalizedPosting{}, fmt.Errorf(
				"VALIDATION_ERROR: invalid side at line %d",
				index+1,
			)
		}

		transactionAmount := debit
		if transactionAmount.IsZero() {
			transactionAmount = credit
		}
		functionalAmount, err := normalizeFunctionalAmount(
			currency,
			line.FunctionalAmount,
			transactionAmount,
			rate,
		)
		if err != nil {
			return NormalizedPosting{}, fmt.Errorf(
				"VALIDATION_ERROR: functional_amount at line %d: %w",
				index+1,
				err,
			)
		}

		normalized := NormalizedPostingLine{
			Debit: debit, Credit: credit, Currency: currency, ExchangeRate: rate,
		}
		if debit.GreaterThan(decimal.Zero) {
			normalized.BaseDebit = functionalAmount
		} else {
			normalized.BaseCredit = functionalAmount
		}
		result.Lines = append(result.Lines, normalized)
		totalDebit = totalDebit.Add(debit)
		totalCredit = totalCredit.Add(credit)
		totalBaseDebit = totalBaseDebit.Add(normalized.BaseDebit)
		totalBaseCredit = totalBaseCredit.Add(normalized.BaseCredit)
	}

	if totalDebit.IsZero() || !totalDebit.Equal(totalCredit) {
		return NormalizedPosting{}, fmt.Errorf(
			"%w: transaction debits=%s credits=%s",
			ErrUnbalancedPosting,
			totalDebit,
			totalCredit,
		)
	}
	if totalBaseDebit.IsZero() || !totalBaseDebit.Equal(totalBaseCredit) {
		return NormalizedPosting{}, fmt.Errorf(
			"%w: functional debits=%s credits=%s",
			ErrUnbalancedPosting,
			totalBaseDebit,
			totalBaseCredit,
		)
	}
	return result, nil
}

func validatePostingMetadata(command PostingCommand) error {
	if strings.TrimSpace(command.CommandID) == "" ||
		strings.TrimSpace(command.OrganizationID) == "" ||
		strings.TrimSpace(command.IdempotencyKey) == "" ||
		len(command.IdempotencyHash) != 64 ||
		strings.TrimSpace(command.CorrelationID) == "" ||
		!command.Audit.Valid() ||
		command.Audit.CorrelationID != command.CorrelationID ||
		strings.TrimSpace(command.SourceType) == "" ||
		strings.TrimSpace(command.SourceID) == "" ||
		command.SourceVersion < 1 ||
		!ValidPostingDigest(command.SnapshotDigest, true) ||
		command.EffectiveAt.IsZero() ||
		strings.TrimSpace(command.Description) == "" ||
		len(command.Lines) < 2 {
		return errors.New("VALIDATION_ERROR")
	}

	hasRelatedSource := command.RelatedSource != nil
	hasOriginalJournal := strings.TrimSpace(command.OriginalJournalEntryID) != ""
	if hasRelatedSource != hasOriginalJournal {
		return errors.New("VALIDATION_ERROR")
	}
	if requiresOriginalPosting(command.SourceType) && !hasRelatedSource {
		return errors.New("VALIDATION_ERROR")
	}
	if !hasRelatedSource {
		return nil
	}

	related := command.RelatedSource
	if strings.TrimSpace(related.Type) == "" ||
		strings.TrimSpace(related.ID) == "" ||
		related.Version < 1 ||
		!ValidPostingDigest(related.Digest, false) ||
		(related.Type == command.SourceType &&
			related.ID == command.SourceID &&
			related.Version == command.SourceVersion) {
		return errors.New("VALIDATION_ERROR")
	}
	if _, err := uuid.Parse(command.OriginalJournalEntryID); err != nil {
		return errors.New("VALIDATION_ERROR")
	}
	return nil
}

func normalizePostingExchangeRate(currency, raw string) (decimal.Decimal, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		if currency == "ARS" {
			return decimal.NewFromInt(1), nil
		}
		return decimal.Zero, errors.New("exchange_rate is required for foreign currency")
	}
	rate, err := parseExactPostingDecimal(
		raw,
		exchangeRatePrecision,
		exchangeRateScale,
		false,
	)
	if err != nil {
		return decimal.Zero, err
	}
	if currency == "ARS" && !rate.Equal(decimal.NewFromInt(1)) {
		return decimal.Zero, errors.New("ARS exchange_rate must be one")
	}
	return rate, nil
}

func normalizeFunctionalAmount(
	currency string,
	raw string,
	transactionAmount decimal.Decimal,
	exchangeRate decimal.Decimal,
) (decimal.Decimal, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		if currency != "ARS" {
			return decimal.Zero, errors.New(
				"functional_amount is required for foreign currency",
			)
		}
		return transactionAmount, nil
	}
	value, err := parseExactPostingDecimal(
		raw,
		postingAmountPrecision,
		postingAmountScale,
		false,
	)
	if err != nil {
		return decimal.Zero, err
	}

	difference := value.Sub(transactionAmount.Mul(exchangeRate)).Abs()
	if currency == "ARS" {
		if !difference.IsZero() {
			return decimal.Zero, errors.New(
				"ARS functional_amount must equal transaction amount",
			)
		}
		return value, nil
	}
	if difference.GreaterThan(decimal.New(1, -2)) {
		return decimal.Zero, errors.New("functional_amount differs from exchange_rate")
	}
	return value, nil
}

func parseExactPostingDecimal(
	raw string,
	precision int32,
	scale int32,
	allowZero bool,
) (decimal.Decimal, error) {
	if raw != strings.TrimSpace(raw) || !unsignedPostingDecimal.MatchString(raw) {
		return decimal.Zero, errors.New("invalid unsigned base-ten decimal")
	}
	// shopspring/decimal compares values rather than their textual scale, so
	// 1.000000000 is equal to its eight-place truncation. Reject excessive
	// fractional digits from the wire representation before PostgreSQL can
	// silently round numeric columns.
	if dot := strings.IndexByte(raw, '.'); dot >= 0 && len(raw)-dot-1 > int(scale) {
		return decimal.Zero, fmt.Errorf("decimal exceeds scale %d", scale)
	}
	value, err := decimal.NewFromString(raw)
	if err != nil || value.IsNegative() || (!allowZero && value.IsZero()) {
		return decimal.Zero, errors.New("invalid unsigned base-ten decimal")
	}
	if !value.Equal(value.Truncate(scale)) {
		return decimal.Zero, fmt.Errorf("decimal exceeds scale %d", scale)
	}
	integerLimit := decimal.New(1, precision-scale)
	if value.GreaterThanOrEqual(integerLimit) {
		return decimal.Zero, fmt.Errorf("decimal exceeds precision %d", precision)
	}
	return value, nil
}

// NormalizeApplicationAmount validates the textual amount before PostgreSQL
// can round it to numeric(28,8). In particular, trailing fractional zeroes
// beyond scale eight are rejected instead of silently accepted.
func NormalizeApplicationAmount(raw string) (decimal.Decimal, error) {
	if raw != strings.TrimSpace(raw) || !unsignedPostingDecimal.MatchString(raw) {
		return decimal.Zero, errors.New("VALIDATION_ERROR")
	}
	if dot := strings.IndexByte(raw, '.'); dot >= 0 && len(raw)-dot-1 > int(postingAmountScale) {
		return decimal.Zero, errors.New("VALIDATION_ERROR")
	}
	value, err := decimal.NewFromString(raw)
	if err != nil || !ValidApplicationAmount(value) {
		return decimal.Zero, errors.New("VALIDATION_ERROR")
	}
	return value, nil
}

// ValidApplicationAmount protects every adapter, including callers that pass
// decimal.Decimal directly rather than the canonical HTTP string.
func ValidApplicationAmount(value decimal.Decimal) bool {
	return value.GreaterThan(decimal.Zero) &&
		value.Exponent() >= -postingAmountScale &&
		value.LessThan(maximumPostingAmount)
}

func supportedPostingCurrency(currency string) bool {
	switch currency {
	case "ARS", "USD", "EUR":
		return true
	default:
		return false
	}
}

func ValidPostingDigest(value string, required bool) bool {
	if value == "" {
		return !required
	}
	if len(value) != 64 {
		return false
	}
	for _, character := range value {
		isDigit := character >= '0' && character <= '9'
		isLowerHex := character >= 'a' && character <= 'f'
		isUpperHex := character >= 'A' && character <= 'F'
		if !isDigit && !isLowerHex && !isUpperHex {
			return false
		}
	}
	return true
}

func requiresOriginalPosting(sourceType string) bool {
	sourceType = strings.ToLower(strings.TrimSpace(sourceType))
	return strings.Contains(sourceType, "credit_note") ||
		strings.Contains(sourceType, "debit_note")
}
