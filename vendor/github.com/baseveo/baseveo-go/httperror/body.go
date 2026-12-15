package httperror

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/baseveo/baseveo-go/suggest"
)

// BodyDecoder reads JSON request bodies into structs, and answers with the shared error format
// when it cannot: reason invalid_json with the position of a syntax error, unknown_field with
// the accepted fields, invalid_field_type, or body_too_large.
type BodyDecoder struct {
	// ErrorCode goes in the "error" field of every answer, such as "invalid_request". Each
	// service already has its own code for a bad request, so the decoder takes it.
	ErrorCode string
	// MaxBytes caps the body. A larger body gets 413 with reason body_too_large.
	MaxBytes int64
}

// Decode reads the JSON object of request into target, a pointer to a struct, and rejects
// fields target does not have. It returns false after answering when the body cannot be read;
// the handler must then stop.
func (decoder BodyDecoder) Decode(writer http.ResponseWriter, request *http.Request, target any) bool {
	body, err := io.ReadAll(http.MaxBytesReader(writer, request.Body, decoder.MaxBytes))
	if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
		Write(writer, http.StatusRequestEntityTooLarge, Response{
			Error:     decoder.ErrorCode,
			Reason:    "body_too_large",
			Message:   "request body must not exceed " + describeSize(decoder.MaxBytes),
			Parameter: "body",
		})
		return false
	}
	if err != nil {
		Write(writer, http.StatusBadRequest, Response{Error: decoder.ErrorCode, Message: "request body could not be read"})
		return false
	}

	jsonDecoder := json.NewDecoder(bytes.NewReader(body))
	jsonDecoder.DisallowUnknownFields()
	if err := jsonDecoder.Decode(target); err != nil {
		Write(writer, http.StatusBadRequest, decoder.bodyError(body, target, err))
		return false
	}
	return true
}

func (decoder BodyDecoder) bodyError(body []byte, target any, err error) Response {
	invalidJSON := Response{
		Error: decoder.ErrorCode, Reason: "invalid_json", Message: "request body must be a JSON object", Parameter: "body",
	}
	syntaxError, isSyntaxError := errors.AsType[*json.SyntaxError](err)
	typeError, isTypeError := errors.AsType[*json.UnmarshalTypeError](err)
	switch {
	case isSyntaxError:
		if syntaxError.Offset > 0 && int(syntaxError.Offset) <= len(body) {
			// Clients count characters, not bytes: a name like "prénom" must not shift the position.
			invalidJSON.Position = utf8.RuneCount(body[:syntaxError.Offset])
		}
		return invalidJSON
	case isTypeError && typeError.Field != "":
		return Response{
			Error:     decoder.ErrorCode,
			Reason:    "invalid_field_type",
			Message:   fmt.Sprintf("field %q must be %s", typeError.Field, describeType(typeError.Type)),
			Parameter: typeError.Field,
		}
	}
	// encoding/json has no typed error for an unknown field, only this stable message.
	if quoted, found := strings.CutPrefix(err.Error(), "json: unknown field "); found {
		name, unquoteErr := strconv.Unquote(quoted)
		if unquoteErr == nil {
			fields := jsonFields(target)
			return Response{
				Error:      decoder.ErrorCode,
				Reason:     "unknown_field",
				Message:    fmt.Sprintf("unknown field %q", name),
				Parameter:  name,
				Expected:   fields,
				Suggestion: suggest.Closest(name, fields),
			}
		}
	}
	// An empty body, an array or a string: not an object at all.
	return invalidJSON
}

// jsonFields lists the JSON names of the fields of the struct target points to, in order.
func jsonFields(target any) []string {
	targetType := reflect.TypeOf(target)
	for targetType.Kind() == reflect.Pointer {
		targetType = targetType.Elem()
	}
	var names []string
	for field := range targetType.Fields() {
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if name != "" && name != "-" && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	return names
}

// describeType names a Go type the way a client sees it in JSON.
func describeType(valueType reflect.Type) string {
	for valueType.Kind() == reflect.Pointer {
		valueType = valueType.Elem()
	}
	switch valueType.Kind() {
	case reflect.String:
		return "a string"
	case reflect.Bool:
		return "true or false"
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64:
		return "a number"
	case reflect.Slice, reflect.Array:
		return "an array"
	case reflect.Map, reflect.Struct:
		return "an object"
	default:
		return "a " + valueType.Kind().String()
	}
}

// describeSize writes a byte count the way the limits are set: in MiB or KiB when it divides.
func describeSize(size int64) string {
	switch {
	case size >= 1<<20 && size%(1<<20) == 0:
		return strconv.FormatInt(size>>20, 10) + " MiB"
	case size >= 1<<10 && size%(1<<10) == 0:
		return strconv.FormatInt(size>>10, 10) + " KiB"
	default:
		return strconv.FormatInt(size, 10) + " bytes"
	}
}
