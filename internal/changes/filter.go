package changes

import (
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
)

const (
	// maximumConditions and maximumListValues bound the work one subscription adds to every
	// change of its table.
	maximumConditions = 10
	maximumListValues = 100
)

// Operator is how a filter compares a column with its values.
type Operator string

// Operators of a filter, written as the REST API writes them.
const (
	Equal          Operator = "eq"
	NotEqual       Operator = "neq"
	LessThan       Operator = "lt"
	LessOrEqual    Operator = "lte"
	GreaterThan    Operator = "gt"
	GreaterOrEqual Operator = "gte"
	In             Operator = "in"
)

// operators are the values an operator accepts.
var operators = []string{
	string(Equal), string(NotEqual), string(LessThan), string(LessOrEqual),
	string(GreaterThan), string(GreaterOrEqual), string(In),
}

var (
	// ErrFilterValue reports a filter value that the column's type does not accept.
	ErrFilterValue = errors.New("filter value does not fit the column's type")
	// ErrFilterType reports a column whose type has no such comparison.
	ErrFilterType = errors.New("column type does not support the filter's operator")
)

// Filter keeps the changes whose column compares with Values as Operator says. A NULL column
// matches no filter, NotEqual included, as in SQL.
type Filter struct {
	Column   string
	Operator Operator
	// Values holds one value, or from 1 to maximumListValues for In.
	Values []string
}

// filterList is the filter field of a message: one condition, or a list that must all hold.
type filterList []string

// UnmarshalJSON accepts a string or an array of strings. An empty string is no filter.
func (list *filterList) UnmarshalJSON(data []byte) error {
	var single string
	if json.Unmarshal(data, &single) == nil {
		*list = nil
		if single != "" {
			*list = filterList{single}
		}
		return nil
	}
	// Pointers tell a null element, which is refused, from an empty string.
	var several []*string
	if json.Unmarshal(data, &several) != nil || slices.Contains(several, nil) {
		return &json.UnmarshalTypeError{Value: "value", Type: reflect.TypeFor[filterList](), Field: "filter"}
	}
	*list = make(filterList, 0, len(several))
	for _, condition := range several {
		*list = append(*list, *condition)
	}
	return nil
}

// key identifies the list, so that subscribers with the same one share their queries.
func (list filterList) key() string {
	quoted := make([]string, 0, len(list))
	for _, condition := range list {
		quoted = append(quoted, fmt.Sprintf("%q", condition))
	}
	return strings.Join(quoted, ",")
}

func parseFilters(list filterList) ([]Filter, error) {
	if len(list) > maximumConditions {
		return nil, invalidFilter("too_many_conditions", fmt.Sprintf("a filter has at most %d conditions, not %d", maximumConditions, len(list)))
	}
	filters := make([]Filter, 0, len(list))
	for _, condition := range list {
		filter, err := parseFilter(condition)
		if err != nil {
			return nil, err
		}
		filters = append(filters, filter)
	}
	return filters, nil
}

// parseFilter reads "column=operator.value", or "column=in.(value,value)".
func parseFilter(condition string) (Filter, error) {
	column, expression, found := strings.Cut(condition, "=")
	operator, argument, hasOperator := strings.Cut(expression, ".")
	if !found || column == "" || !hasOperator {
		return Filter{}, invalidFilter("invalid_filter_syntax", "filter must look like column=eq.value")
	}
	if !slices.Contains(operators, operator) {
		return Filter{}, invalidFilter("unsupported_operator", fmt.Sprintf("operator %q is not supported", operator), operators...)
	}
	filter := Filter{Column: column, Operator: Operator(operator), Values: []string{argument}}
	if filter.Operator == In {
		values, err := parseList(argument)
		if err != nil {
			return Filter{}, err
		}
		filter.Values = values
	}
	return filter, nil
}

// parseList reads "(a,b,"c,d")" as the REST API does: double quotes protect commas, and between
// them \" is a quote and \\ a backslash. An empty list, which nothing could match, is refused.
func parseList(argument string) ([]string, error) {
	inner, opened := strings.CutPrefix(argument, "(")
	inner, closed := strings.CutSuffix(inner, ")")
	if !opened || !closed || inner == "" {
		return nil, invalidFilter("malformed_list", "in expects a list such as in.(1,2,3)")
	}
	var (
		values  []string
		current strings.Builder
		quoted  bool
	)
	for index := 0; index < len(inner); index++ {
		switch character := inner[index]; {
		case character == '\\' && quoted:
			index++
			if index == len(inner) || inner[index] != '"' && inner[index] != '\\' {
				return nil, invalidFilter("malformed_list", `in double quotes, a backslash must be followed by " or \`, `\"`, `\\`)
			}
			current.WriteByte(inner[index])
		case character == '"':
			quoted = !quoted
		case character == ',' && !quoted:
			values = append(values, current.String())
			current.Reset()
		default:
			current.WriteByte(character)
		}
	}
	if quoted {
		return nil, invalidFilter("malformed_list", "unclosed quote in list")
	}
	values = append(values, current.String())
	if len(values) > maximumListValues {
		return nil, invalidFilter("too_many_values", fmt.Sprintf("in accepts at most %d values, not %d", maximumListValues, len(values)))
	}
	return values, nil
}

func invalidFilter(reason, message string, expected ...string) *refusalError {
	return &refusalError{code: "invalid_filter", reason: reason, parameter: "filter", message: message, expected: expected}
}

// filtersOutsideKey reports whether a filter compares a deleted row's old value outside its
// primary key. That value comes from the stream, which ignores row level security: matching it
// would tell a subscriber the content of rows they may not read.
func filtersOutsideKey(table TableInfo, filters []Filter) bool {
	return slices.ContainsFunc(filters, func(filter Filter) bool {
		return !slices.Contains(table.Key, filter.Column)
	})
}
