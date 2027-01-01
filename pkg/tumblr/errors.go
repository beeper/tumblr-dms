package tumblr

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	"go.mau.fi/util/shape"
)

const (
	maxErrorDetailRunes    = 180
	errCodeInvalidAPIToken = 1013
	errCodeCSRFMismatch    = 1023
)

var (
	errorBearerPattern               = regexp.MustCompile(`(?i)\bbearer\s+[A-Za-z0-9._~+/=-]+`)
	errorHeaderSecretPattern         = regexp.MustCompile(`(?i)\b(authorization|cookie|set-cookie|x-csrf(?:-token)?)\s*[:=]\s*[^,\r\n]+`)
	errorTokenPattern                = regexp.MustCompile(`(?i)\b(api[_-]?token|csrf[_-]?token|csrf|oauth[_-]?token|access[_-]?token|refresh[_-]?token|session[_-]?id|token|password|secret|sid|pfu|tmgioct)\s*[:=]\s*[^,\s;)}\]>]+`)
	errorTumblrIDPattern             = regexp.MustCompile(`(?i)\b(conversation[_-]?id|message[_-]?id|participants?|blog[_-]?(?:name|uuid)|blog|username|tumblelog|uuid)\s*[:=]\s*[^,\s;)}\]]+`)
	errorMsgPattern                  = regexp.MustCompile(`(?i)\b(msg\s*[:=]\s*)[^,\r\n"')}\]]+`)
	errorJSONFieldPattern            = regexp.MustCompile(`(?i)("(?:conversation_id|conversationId|message_id|messageId|participants?|blog_name|blogName|blog_uuid|blogUUID|blog|username|tumblelog|uuid|name|text|message|body|msg|api_token|apiToken|csrf_token|csrfToken|csrf-token|csrf|x-csrf|x-csrf-token|oauth_token|oauthToken|access_token|accessToken|refresh_token|refreshToken|token|password|secret|sid|pfu|tmgioct|cookie|authorization|session_id|sessionId)"\s*:\s*")([^"\\]*(?:\\.[^"\\]*)*)("|$)`)
	errorSingleQuoteSecretPattern    = regexp.MustCompile(`(?i)('(?:api_token|apiToken|csrf_token|csrfToken|csrf-token|csrf|x-csrf|x-csrf-token|oauth_token|oauthToken|access_token|accessToken|refresh_token|refreshToken|token|password|secret|sid|pfu|tmgioct|cookie|authorization|session_id|sessionId)'\s*:\s*')([^'\\]*(?:\\.[^'\\]*)*)('|$)`)
	errorEscapedJSONSecretPattern    = regexp.MustCompile(`(?i)(\\"(?:api_token|apiToken|csrf_token|csrfToken|csrf-token|csrf|x-csrf|x-csrf-token|oauth_token|oauthToken|access_token|accessToken|refresh_token|refreshToken|token|password|secret|sid|pfu|tmgioct|cookie|authorization|session_id|sessionId)\\"\s*:\s*\\")((?:\\\\.|\\[^"\\]|[^"\\])*)(\\"|$)`)
	errorHTMLEntityJSONSecretPattern = regexp.MustCompile(`(?i)((?:&quot;|&#34;|&#x22;|&apos;|&#39;|&#x27;)(?:api_token|apiToken|csrf_token|csrfToken|csrf-token|csrf|x-csrf|x-csrf-token|oauth_token|oauthToken|access_token|accessToken|refresh_token|refreshToken|token|password|secret|sid|pfu|tmgioct|cookie|authorization|session_id|sessionId)(?:&quot;|&#34;|&#x22;|&apos;|&#39;|&#x27;)\s*:\s*(?:&quot;|&#34;|&#x22;|&apos;|&#39;|&#x27;))([^"]*?)(&quot;|&#34;|&#x22;|&apos;|&#39;|&#x27;|"|$)`)
	errorHTMLTagPattern              = regexp.MustCompile(`(?i)<(?:meta|input)\b(?:[^>"']|"[^"]*(?:"|$)|'[^']*(?:'|$))*(?:>|$)`)
	errorHTMLSecretHintPattern       = regexp.MustCompile(`(?i)(?:csrf|token|secret|password|cookie|auth|(?:^|[^a-z0-9])(?:sid|pfu|tmgioct)(?:$|[^a-z0-9]))`)
	errorHTMLAttrValuePattern        = regexp.MustCompile(`(?i)(^|[\s"'])(content|value)(\s*=\s*)(?:"([^"]*)("|$)|'([^']*)('|$)|([^\s>]+))`)
	errorJSONArrayPattern            = regexp.MustCompile(`(?i)("(?:participants|participant|blog|username|tumblelog|msg)"\s*:\s*)\[[^\]]*\]`)
	errorEmailPattern                = regexp.MustCompile(`[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}`)
	errorURLPattern                  = regexp.MustCompile(`https?://[^\s"'<>]+`)
	errorUUIDPattern                 = regexp.MustCompile(`\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b`)
	errorLongIDPattern               = regexp.MustCompile(`\b[0-9]{12,}\b`)
	errorLongSecretPattern           = regexp.MustCompile(`\b[A-Za-z0-9._~+/=-]{32,}\b`)
)

type Error struct {
	StatusCode      int
	Status          string
	Errors          []APIError
	Body            string
	ErrorCode       string
	CaptchaRequired bool
	ResponseShape   []string
	ResponseHeaders []string
	requestCSRF     string
	responseCSRF    string
	csrfRotated     bool
}

// MessageSendError records whether Tumblr definitely rejected a message or
// whether the request may have reached Tumblr without a usable acknowledgement.
// Callers must never replay a send with an unknown outcome.
type MessageSendError struct {
	Err              error
	Definite         bool
	authRefreshError error
}

func (e *MessageSendError) Error() string {
	if e == nil || e.Err == nil {
		return "tumblr message send failed"
	}
	return e.Err.Error()
}

func (e *MessageSendError) Unwrap() error {
	if e == nil {
		return nil
	}
	if e.authRefreshError != nil {
		return errors.Join(e.Err, e.authRefreshError)
	}
	return e.Err
}

// AuthRefreshFailed reports whether Tumblr rejected the message for its
// credentials and loading fresh credentials afterwards failed, so the
// rejection doesn't describe the session we have now.
func (e *MessageSendError) AuthRefreshFailed() bool {
	return e != nil && e.authRefreshError != nil
}

func IsMessageSendOutcomeUnknown(err error) bool {
	var sendErr *MessageSendError
	return errors.As(err, &sendErr) && !sendErr.Definite
}

func (e *Error) Error() string {
	if e == nil {
		return "tumblr API returned an empty error"
	}
	if len(e.Errors) > 0 {
		status := strconv.Itoa(e.StatusCode)
		if e.Errors[0].Code != 0 {
			status = fmt.Sprintf("%d.%d", e.StatusCode, e.Errors[0].Code)
		}
		detail := e.Errors[0].Detail
		if detail == "" {
			detail = e.Errors[0].Title
		}
		detail = safeErrorDetail(detail)
		if detail == "" {
			detail = safeErrorDetail(e.Status)
		}
		if detail == "" {
			return fmt.Sprintf("tumblr API returned %s", status)
		}
		return fmt.Sprintf("tumblr API returned %s: %s", status, detail)
	}
	if status := safeErrorDetail(e.Status); status != "" {
		return fmt.Sprintf("tumblr API returned %d: %s", e.StatusCode, status)
	}
	return fmt.Sprintf("tumblr API returned %d", e.StatusCode)
}

func (e *Error) IsSessionInvalid() bool {
	if e == nil {
		return false
	}
	if e.StatusCode == http.StatusUnauthorized {
		return true
	}
	for _, apiErr := range e.Errors {
		if apiErr.Logout {
			return true
		}
	}
	return false
}

func (e *Error) IsAuthError() bool {
	return e.IsSessionInvalid()
}

func (e *Error) IsForbidden() bool {
	return e != nil && e.StatusCode == http.StatusForbidden && !e.IsSessionInvalid()
}

func (e *Error) IsNotFound() bool {
	if e == nil {
		return false
	}
	return e.StatusCode == http.StatusNotFound
}

func IsAuthError(err error) bool {
	return IsSessionInvalid(err)
}

func IsSessionInvalid(err error) bool {
	var sendErr *MessageSendError
	if errors.As(err, &sendErr) && sendErr.authRefreshError != nil {
		// The rejected send describes credentials that were already replaced.
		// Only the refresh result can describe the session we have now.
		return IsSessionInvalid(sendErr.authRefreshError)
	}
	var apiErr *Error
	if errors.As(err, &apiErr) && apiErr.IsSessionInvalid() {
		return true
	}
	var bootstrapErr *BootstrapError
	return errors.As(err, &bootstrapErr) && bootstrapErr.IsAuthError()
}

func IsForbidden(err error) bool {
	var apiErr *Error
	return errors.As(err, &apiErr) && apiErr.IsForbidden()
}

func IsIncompleteSession(err error) bool {
	var bootstrapErr *BootstrapError
	return errors.As(err, &bootstrapErr) && bootstrapErr.IsIncompleteSession()
}

func NeedsEmailVerification(err error) bool {
	var apiErr *Error
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusForbidden {
		return false
	}
	for _, item := range apiErr.Errors {
		if item.Code == 7001 {
			return true
		}
	}
	return false
}

func hasAPIErrorCode(err error, code int) bool {
	var apiErr *Error
	if !errors.As(err, &apiErr) {
		return false
	}
	for _, item := range apiErr.Errors {
		if item.Code == code {
			return true
		}
	}
	return false
}

func IsNotFound(err error) bool {
	var apiErr *Error
	return errors.As(err, &apiErr) && apiErr.IsNotFound()
}

func ErrorBody(err error) string {
	var sendErr *MessageSendError
	if errors.As(err, &sendErr) && sendErr.authRefreshError != nil {
		return ErrorBody(sendErr.authRefreshError)
	}
	var bootstrapErr *BootstrapError
	if errors.As(err, &bootstrapErr) && bootstrapErr.Body != "" {
		return bootstrapErr.Body
	}
	var apiErr *Error
	if errors.As(err, &apiErr) && len(apiErr.Errors) == 0 && apiErr.Body != "" {
		return apiErr.Body
	}
	return ""
}

type BootstrapError struct {
	StatusCode      int
	Message         string
	Body            string
	Auth            bool
	Incomplete      bool
	URLShape        string
	ResponseShape   []string
	ResponseHeaders []string
	cause           error
}

type ResponseShapeError struct {
	Message         string
	Cause           error
	ResponseShape   []string
	ResponseHeaders []string
	URLShape        string
	KeyNames        []string
}

func (e *ResponseShapeError) Error() string {
	if e == nil {
		return "tumblr response shape error"
	}
	if e.Cause != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Cause)
	}
	return e.Message
}

func (e *ResponseShapeError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

func ErrorShape(err error) []string {
	var sendErr *MessageSendError
	if errors.As(err, &sendErr) && sendErr.authRefreshError != nil {
		return ErrorShape(sendErr.authRefreshError)
	}
	var shapeErr *ResponseShapeError
	if errors.As(err, &shapeErr) && len(shapeErr.ResponseShape) > 0 {
		return shapeErr.ResponseShape
	}
	var bootstrapErr *BootstrapError
	if errors.As(err, &bootstrapErr) && len(bootstrapErr.ResponseShape) > 0 {
		return bootstrapErr.ResponseShape
	}
	var mediaErr *MediaDownloadError
	if errors.As(err, &mediaErr) && len(mediaErr.ResponseShape) > 0 {
		return mediaErr.ResponseShape
	}
	var apiErr *Error
	if errors.As(err, &apiErr) && len(apiErr.ResponseShape) > 0 {
		return apiErr.ResponseShape
	}
	return nil
}

func ErrorHeaders(err error) []string {
	var sendErr *MessageSendError
	if errors.As(err, &sendErr) && sendErr.authRefreshError != nil {
		return ErrorHeaders(sendErr.authRefreshError)
	}
	var shapeErr *ResponseShapeError
	if errors.As(err, &shapeErr) && len(shapeErr.ResponseHeaders) > 0 {
		return shapeErr.ResponseHeaders
	}
	var bootstrapErr *BootstrapError
	if errors.As(err, &bootstrapErr) && len(bootstrapErr.ResponseHeaders) > 0 {
		return bootstrapErr.ResponseHeaders
	}
	var mediaErr *MediaDownloadError
	if errors.As(err, &mediaErr) && len(mediaErr.ResponseHeaders) > 0 {
		return mediaErr.ResponseHeaders
	}
	var apiErr *Error
	if errors.As(err, &apiErr) && len(apiErr.Errors) == 0 && len(apiErr.ResponseHeaders) > 0 {
		return apiErr.ResponseHeaders
	}
	return nil
}

func ErrorURLShape(err error) string {
	var sendErr *MessageSendError
	if errors.As(err, &sendErr) && sendErr.authRefreshError != nil {
		return ErrorURLShape(sendErr.authRefreshError)
	}
	var shapeErr *ResponseShapeError
	if errors.As(err, &shapeErr) && shapeErr.URLShape != "" {
		return shapeErr.URLShape
	}
	var bootstrapErr *BootstrapError
	if errors.As(err, &bootstrapErr) && bootstrapErr.URLShape != "" {
		return bootstrapErr.URLShape
	}
	var mediaErr *MediaDownloadError
	if errors.As(err, &mediaErr) && mediaErr.URLShape != "" {
		return mediaErr.URLShape
	}
	return ""
}

func ErrorKeyNames(err error) []string {
	var sendErr *MessageSendError
	if errors.As(err, &sendErr) && sendErr.authRefreshError != nil {
		return ErrorKeyNames(sendErr.authRefreshError)
	}
	var shapeErr *ResponseShapeError
	if errors.As(err, &shapeErr) && len(shapeErr.KeyNames) > 0 {
		return shapeErr.KeyNames
	}
	return nil
}

func HasDriftErrorShape(err error) bool {
	var sendErr *MessageSendError
	if errors.As(err, &sendErr) && sendErr.authRefreshError != nil {
		return HasDriftErrorShape(sendErr.authRefreshError)
	}
	var shapeErr *ResponseShapeError
	if errors.As(err, &shapeErr) {
		return true
	}
	var bootstrapErr *BootstrapError
	if errors.As(err, &bootstrapErr) && (bootstrapErr.URLShape != "" || len(bootstrapErr.ResponseShape) > 0) {
		return true
	}
	var mediaErr *MediaDownloadError
	if errors.As(err, &mediaErr) && (mediaErr.URLShape != "" || len(mediaErr.ResponseShape) > 0) {
		return true
	}
	var apiErr *Error
	if errors.As(err, &apiErr) && len(apiErr.Errors) == 0 &&
		apiErr.StatusCode >= http.StatusBadRequest && apiErr.StatusCode < http.StatusInternalServerError &&
		apiErr.StatusCode != http.StatusNotFound && apiErr.StatusCode != http.StatusTooManyRequests &&
		len(apiErr.ResponseShape) > 0 && !(len(apiErr.ResponseShape) == 1 && apiErr.ResponseShape[0] == "invalid") {
		return true
	}
	return false
}

func jsonBodyShape(data []byte, maxDepth int) []string {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || (trimmed[0] != '{' && trimmed[0] != '[') {
		return nil
	}
	return shape.JSON(trimmed, maxDepth)
}

func (e *BootstrapError) Error() string {
	if e == nil {
		return "tumblr bootstrap returned an empty error"
	}
	return e.Message
}

func (e *BootstrapError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func (e *BootstrapError) IsAuthError() bool {
	return e != nil && e.Auth
}

func (e *BootstrapError) IsIncompleteSession() bool {
	return e != nil && e.Incomplete
}

type requestError struct {
	message string
	cause   error
}

func (e *requestError) Error() string {
	return e.message
}

func (e *requestError) Unwrap() error {
	return e.cause
}

func safeErrorDetail(input string) string {
	cleaned := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, strings.ToValidUTF8(input, ""))
	detail := strings.Join(strings.Fields(cleaned), " ")
	if detail == "" {
		return ""
	}
	detail = redactHTMLSecretTags(detail)
	detail = errorJSONFieldPattern.ReplaceAllString(detail, "$1<redacted>$3")
	detail = errorSingleQuoteSecretPattern.ReplaceAllString(detail, "$1<redacted>$3")
	detail = errorEscapedJSONSecretPattern.ReplaceAllString(detail, "$1<redacted>$3")
	detail = errorHTMLEntityJSONSecretPattern.ReplaceAllString(detail, "$1<redacted>$3")
	detail = errorJSONArrayPattern.ReplaceAllString(detail, `$1["<redacted>"]`)
	detail = errorBearerPattern.ReplaceAllString(detail, "Bearer <redacted>")
	detail = errorHeaderSecretPattern.ReplaceAllString(detail, "$1: <redacted>")
	detail = errorTokenPattern.ReplaceAllString(detail, "$1=<redacted>")
	detail = errorTumblrIDPattern.ReplaceAllString(detail, "$1=<redacted>")
	detail = errorMsgPattern.ReplaceAllString(detail, "$1<redacted>")
	detail = errorEmailPattern.ReplaceAllString(detail, "<email>")
	detail = errorURLPattern.ReplaceAllString(detail, "<url>")
	detail = errorUUIDPattern.ReplaceAllString(detail, "<id>")
	detail = errorLongIDPattern.ReplaceAllString(detail, "<id>")
	detail = errorLongSecretPattern.ReplaceAllString(detail, "<redacted>")
	return truncateRunes(detail, maxErrorDetailRunes)
}

func redactHTMLSecretTags(input string) string {
	return errorHTMLTagPattern.ReplaceAllStringFunc(input, func(tag string) string {
		if !errorHTMLSecretHintPattern.MatchString(tag) {
			return tag
		}
		return errorHTMLAttrValuePattern.ReplaceAllStringFunc(tag, func(match string) string {
			sub := errorHTMLAttrValuePattern.FindStringSubmatch(match)
			if len(sub) < 9 {
				return match
			}
			prefix := sub[1] + sub[2] + sub[3]
			if sub[8] != "" {
				return prefix + "<redacted>"
			}
			if sub[5] != "" || strings.HasPrefix(strings.TrimPrefix(match, prefix), `"`) {
				return prefix + `"` + "<redacted>" + sub[5]
			}
			return prefix + `'` + "<redacted>" + sub[7]
		})
	})
}

func safeErrorBody(body []byte) string {
	if len(body) > maxBootstrapErrorBodyBytes {
		body = body[:maxBootstrapErrorBodyBytes]
	}
	return safeErrorDetail(string(body))
}

func safeAPIMetaStatus(statusCode int, msg string) string {
	if strings.TrimSpace(msg) == "" {
		return ""
	}
	if statusText := http.StatusText(statusCode); statusText != "" {
		return statusText
	}
	if strings.EqualFold(strings.TrimSpace(msg), "OK") {
		return "OK"
	}
	return ""
}

func safeAPIErrors(errors []APIError) []APIError {
	if len(errors) == 0 {
		return nil
	}
	safeErrors := make([]APIError, len(errors))
	for i, apiErr := range errors {
		safeErrors[i] = APIError{
			Title:  safeErrorDetail(apiErr.Title),
			Code:   apiErr.Code,
			Detail: safeErrorDetail(apiErr.Detail),
			Logout: apiErr.Logout,
		}
	}
	return safeErrors
}

func truncateRunes(input string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(input)
	if len(runes) <= maxRunes {
		return input
	}
	return string(runes[:maxRunes]) + "..."
}
