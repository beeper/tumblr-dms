package tumblr

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/textproto"
	"net/url"
	"path"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"go.mau.fi/util/shape"
)

const (
	DefaultWebBaseURL          = "https://www.tumblr.com"
	DefaultAPIBaseURL          = "https://www.tumblr.com/api"
	MaxMessageTextRunes        = 4096
	MaxRequestLimit            = 100
	MaxMessagesPageSize        = 20
	defaultUserAgent           = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125 Safari/537.36"
	DefaultMaxUploadBytes      = 20 * 1024 * 1024
	MaxGIFUploadBytes          = 10 * 1024 * 1024
	MaxUploadPixels            = 43_546_801
	messageUploadTimeout       = 5 * time.Minute
	DefaultMaxDownloadBytes    = 50 * 1024 * 1024
	maxBootstrapPageBytes      = 4 * 1024 * 1024
	maxBootstrapErrorBodyBytes = 4096
	maxAPIResponseBytes        = 8 * 1024 * 1024
	maxIdentifierRunes         = 512

	blogFields             = "?avatar,name,?title,url,?blog_view_url,?can_message,?description,?is_adult,?uuid,?is_private_channel,?posts,?is_group_channel,?primary,?admin,?drafts,?followers,?queue,?has_flagged_posts,?messages,?ask,?can_submit,?mention_key,?timezone_offset,?analytics_url,?is_premium_partner,?is_blogless_advertiser,?is_tumblrpay_onboarded,?theme,?tumblrmart_orders"
	conversationBlogFields = "?avatar,name,?seconds_since_last_activity,url,?blog_view_url,?uuid,?theme,?description_npf,?is_adult,?primary"
	suggestionBlogFields   = "?avatar,?title,name,?theme,url,?blog_view_url,?is_adult,?uuid"
)

var (
	apiURLRe           = regexp.MustCompile(`"apiUrl"\s*:\s*"([^"]+)"`)
	apiTokenRe         = regexp.MustCompile(`"API_TOKEN"\s*:\s*"([^"]+)"`)
	csrfTokenRe        = regexp.MustCompile(`"csrfToken"\s*:\s*"([^"]*)"`)
	recaptchaSiteKeyRe = regexp.MustCompile(`"recaptchaV3PublicKey"\s*:\s*\{\s*"value"\s*:\s*"([^"]+)"`)
	loggedOutRe        = regexp.MustCompile(`"isLoggedIn"\s*:\s*false`)
)

var authRefreshRetryDelays = []time.Duration{
	3 * time.Second,
	6 * time.Second,
}

type Options struct {
	WebBaseURL string
	APIBaseURL string
	UserAgent  string
	Cookies    *CookieJar
	APIToken   string
	CSRFToken  string
	APIVersion string
	HTTPClient *http.Client
}

type Client struct {
	mu               sync.RWMutex
	authRefreshLock  chan struct{}
	authGeneration   uint64
	sessionCheckGen  uint64
	webBaseURL       string
	apiBaseURL       string
	userAgent        string
	apiToken         string
	csrfToken        string
	apiVersion       string
	recaptchaSiteKey string
	httpClient       *http.Client
	cookies          *CookieJar
}

type ImageUpload struct {
	Data        []byte
	FileName    string
	ContentType string
}

func NewClient(opts Options) *Client {
	webBaseURL := normalizeConfiguredBaseURL(opts.WebBaseURL, DefaultWebBaseURL)
	apiBaseURL := normalizeConfiguredBaseURL(opts.APIBaseURL, DefaultAPIBaseURL)
	userAgent := normalizeUserAgent(opts.UserAgent)
	httpClient := opts.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	httpClientClone := *httpClient
	cookies := opts.Cookies
	if cookies == nil {
		cookies = NewCookieJar(nil)
	}
	httpClientClone.Jar = cookies
	return &Client{
		authRefreshLock: make(chan struct{}, 1),
		webBaseURL:      webBaseURL,
		apiBaseURL:      apiBaseURL,
		userAgent:       userAgent,
		apiToken:        normalizeBearerToken(opts.APIToken),
		csrfToken:       normalizeOptionalHeaderCredential(opts.CSRFToken),
		apiVersion:      normalizeOptionalHeaderCredential(opts.APIVersion),
		httpClient:      &httpClientClone,
		cookies:         cookies,
	}
}

func normalizeUserAgent(input string) string {
	input = strings.TrimSpace(input)
	if input == "" || containsHTTPHeaderControl(input) {
		return defaultUserAgent
	}
	return input
}

func normalizeConfiguredBaseURL(rawURL, fallback string) string {
	rawURL = strings.TrimSpace(rawURL)
	if rawURL == "" {
		return fallback
	}
	parsed, err := url.Parse(rawURL)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return fallback
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return fallback
	}
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.ForceQuery = false
	parsed.Fragment = ""
	parsed.Opaque = ""
	normalized := strings.TrimRight(parsed.String(), "/")
	if normalized == "" {
		return fallback
	}
	return normalized
}

func CookieHeaderFromMap(cookies map[string]string) string {
	return SessionCookieHeader(SessionCookiesFromMap(cookies))
}

func normalizeCookieHeader(input string) string {
	input = strings.TrimSpace(input)
	if input == "" {
		return ""
	}
	if value := HeaderValueFromText(input, "cookie"); value != "" {
		if containsHTTPHeaderControl(value) {
			return ""
		}
		return value
	}
	if containsHTTPHeaderControl(input) {
		return ""
	}
	return input
}

func CookieHeaderHasPair(header string) bool {
	return HasSessionCookies(SessionCookiesFromHeader(header))
}

func validCookieMapPair(key, value string) bool {
	key = strings.TrimSpace(key)
	value = strings.TrimSpace(value)
	if key == "" || value == "" {
		return false
	}
	if strings.ContainsAny(key, "=;") || strings.IndexFunc(key, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) >= 0 {
		return false
	}
	return !strings.Contains(value, ";") && !containsHTTPHeaderControl(value)
}

func containsHTTPHeaderControl(value string) bool {
	return strings.IndexFunc(value, unicode.IsControl) >= 0
}

func normalizeBearerToken(input string) string {
	input = normalizeOptionalHeaderCredential(input)
	if input == "" {
		return ""
	}
	if len(input) < len("bearer") || !strings.EqualFold(input[:len("bearer")], "bearer") {
		return input
	}
	remainder := strings.TrimSpace(input[len("bearer"):])
	if remainder == "" || remainder == input[len("bearer"):] {
		return input
	}
	return normalizeOptionalHeaderCredential(remainder)
}

func normalizeOptionalHeaderCredential(value string) string {
	value = strings.TrimSpace(value)
	if value == "" || containsHTTPHeaderControl(value) {
		return ""
	}
	return value
}

func normalizeHeaderLine(line string) string {
	line = strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(line), `\`))
	for _, prefix := range []string{"-H", "--header"} {
		if strings.HasPrefix(line, prefix+" ") {
			line = strings.TrimSpace(strings.TrimPrefix(line, prefix))
			break
		}
	}
	line = strings.TrimPrefix(line, "$")
	return strings.Trim(strings.TrimSpace(line), `"'`)
}

func headerValue(line, headerName string) (string, bool) {
	name, value, ok := strings.Cut(line, ":")
	if !ok || !strings.EqualFold(strings.TrimSpace(name), headerName) {
		return "", false
	}
	value = strings.TrimSpace(strings.TrimSuffix(value, `\`))
	return value, value != ""
}

func HeaderValueFromText(input, headerName string) string {
	input = strings.TrimSpace(input)
	headerName = strings.TrimSpace(headerName)
	if input == "" || headerName == "" {
		return ""
	}
	for _, line := range strings.Split(input, "\n") {
		line = normalizeHeaderLine(line)
		if value, ok := headerValue(line, headerName); ok {
			return value
		}
	}
	if value, ok := headerValue(input, headerName); ok {
		return value
	}
	return inlineHeaderValue(input, headerName)
}

func inlineHeaderValue(input, headerName string) string {
	needle := strings.ToLower(headerName) + ":"
	lowerInput := strings.ToLower(input)
	searchStart := 0
	for {
		idx := strings.Index(lowerInput[searchStart:], needle)
		if idx < 0 {
			return ""
		}
		idx += searchStart
		if idx == 0 || isInlineHeaderBoundary(input[idx-1]) {
			value := input[idx+len(needle):]
			if end := strings.IndexAny(value, "'\"\r\n"); end >= 0 {
				value = value[:end]
			}
			return strings.TrimSpace(strings.TrimSuffix(value, `\`))
		}
		searchStart = idx + len(needle)
	}
}

func isInlineHeaderBoundary(previous byte) bool {
	return previous == ' ' || previous == '\t' || previous == '\r' || previous == '\n' || previous == '\'' || previous == '"'
}

func NormalizeBlogName(input string) string {
	normalized := strings.TrimSpace(input)
	normalized = strings.TrimPrefix(normalized, "@")
	if normalized == "" {
		return ""
	}
	if parsed, ok := parseBlogURL(normalized); ok {
		if parsed.User != nil {
			return ""
		}
		host := strings.TrimPrefix(strings.ToLower(parsed.Hostname()), "www.")
		if host == "tumblr.com" {
			if hasEscapedPathSeparator(parsed) {
				return ""
			}
			return cleanBlogName(blogNameFromTumblrPath(parsed.Path))
		}
		if strings.HasSuffix(host, ".tumblr.com") {
			return cleanBlogName(strings.TrimSuffix(host, ".tumblr.com"))
		}
		return ""
	}
	if hasInvalidExplicitBlogURLScheme(normalized) {
		return ""
	}
	return cleanBlogName(normalized)
}

func hasEscapedPathSeparator(parsed *url.URL) bool {
	escapedPath := strings.ToLower(parsed.EscapedPath())
	return strings.Contains(escapedPath, "%2f") || strings.Contains(escapedPath, "%5c")
}

func hasInvalidExplicitBlogURLScheme(input string) bool {
	parsed, err := url.Parse(input)
	if err != nil || parsed.Scheme == "" {
		return false
	}
	return (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == ""
}

func parseBlogURL(input string) (*url.URL, bool) {
	parsed, err := url.Parse(input)
	if err == nil && parsed.Host != "" {
		if parsed.Scheme == "http" || parsed.Scheme == "https" || parsed.Scheme == "" {
			return parsed, true
		}
		return nil, false
	}
	firstPart := input
	if slash := strings.IndexByte(firstPart, '/'); slash >= 0 {
		firstPart = firstPart[:slash]
	}
	hostPart := strings.TrimPrefix(strings.ToLower(firstPart), "www.")
	if strings.Contains(hostPart, ":") {
		if host, _, err := net.SplitHostPort(hostPart); err == nil {
			hostPart = strings.TrimPrefix(strings.ToLower(host), "www.")
		}
	}
	if hostPart == "tumblr.com" || strings.HasSuffix(hostPart, ".tumblr.com") {
		parsed, err = url.Parse("https://" + input)
		return parsed, err == nil && parsed.Host != ""
	}
	return nil, false
}

func blogNameFromTumblrPath(path string) string {
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) == 0 || parts[0] == "" {
		return ""
	}
	switch strings.ToLower(parts[0]) {
	case "blog":
		if len(parts) < 2 {
			return ""
		}
		if strings.EqualFold(parts[1], "view") {
			if len(parts) >= 3 {
				return parts[2]
			}
			return ""
		}
		return parts[1]
	case "dashboard":
		if len(parts) >= 3 && strings.EqualFold(parts[1], "blog") {
			return parts[2]
		}
		return ""
	}
	if isReservedTumblrPathSegment(parts[0]) {
		return ""
	}
	return parts[0]
}

func isReservedTumblrPathSegment(segment string) bool {
	switch strings.ToLower(segment) {
	case "activity",
		"dashboard",
		"explore",
		"inbox",
		"likes",
		"login",
		"messaging",
		"new",
		"register",
		"search",
		"settings",
		"tagged":
		return true
	default:
		return false
	}
}

func cleanBlogName(input string) string {
	normalized := strings.TrimSpace(input)
	if normalized == "" {
		return ""
	}
	if strings.ContainsAny(normalized, "/?#\\") {
		return ""
	}
	normalized = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(normalized)), "www.")
	normalized = strings.TrimSuffix(normalized, ".tumblr.com")
	if strings.Contains(normalized, ".") {
		return ""
	}
	if strings.Contains(normalized, ":") {
		return ""
	}
	if containsSpaceOrControl(normalized) {
		return ""
	}
	return normalized
}

func containsSpaceOrControl(value string) bool {
	return strings.IndexFunc(value, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) >= 0
}

func (c *Client) CookieHeader() string {
	return SessionCookieHeader(c.cookies.Values())
}

func (c *Client) APIToken() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.apiToken
}

func (c *Client) CSRFToken() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.csrfToken
}

func (c *Client) APIVersion() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.apiVersion
}

func (c *Client) RecaptchaSiteKey() string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.recaptchaSiteKey
}

func (c *Client) Cookies() *CookieJar {
	return c.cookies
}

func (c *Client) needsBootstrap(mutating bool) bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.apiToken == "" || (mutating && c.csrfToken == "")
}

func (c *Client) hasCSRFToken() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.csrfToken != ""
}

func (c *Client) lockAuthRefresh(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case c.authRefreshLock <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Client) unlockAuthRefresh() {
	<-c.authRefreshLock
}

func (c *Client) Bootstrap(ctx context.Context) error {
	if err := c.lockAuthRefresh(ctx); err != nil {
		return err
	}
	defer c.unlockAuthRefresh()
	return c.bootstrap(ctx)
}

type singleAuthRefreshContextKey struct{}

func WithSingleAuthRefresh(ctx context.Context) context.Context {
	return context.WithValue(ctx, singleAuthRefreshContextKey{}, true)
}

func (c *Client) BootstrapIfNeeded(ctx context.Context) error {
	return c.bootstrapIfNeeded(ctx, false)
}

func (c *Client) bootstrapIfNeeded(ctx context.Context, mutating bool) error {
	if err := c.lockAuthRefresh(ctx); err != nil {
		return err
	}
	defer c.unlockAuthRefresh()
	c.mu.RLock()
	hasAPIToken := c.apiToken != ""
	hasCSRFToken := c.csrfToken != ""
	c.mu.RUnlock()
	if hasAPIToken && (!mutating || hasCSRFToken) {
		return nil
	}
	if mutating && hasAPIToken {
		return c.confirmSessionLocked(ctx, true)
	}
	return c.bootstrap(ctx)
}

func (c *Client) refreshAuthLocked(ctx context.Context, startAttempt int) error {
	for attempt := startAttempt; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := c.bootstrap(ctx)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if single, _ := ctx.Value(singleAuthRefreshContextKey{}).(bool); err == nil || !IsAuthError(err) || single || attempt >= len(authRefreshRetryDelays) {
			return err
		}
		if err := sleepContext(ctx, authRefreshRetryDelays[attempt]); err != nil {
			return err
		}
	}
}

func (c *Client) confirmSessionLocked(ctx context.Context, requireCSRFRotation bool, rejectedCSRF ...string) error {
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		var response json.RawMessage
		err := c.doOnce(ctx, http.MethodGet, "/v2/user/counts", nil, nil, &response)
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if err == nil {
			c.mu.Lock()
			c.sessionCheckGen++
			currentCSRF := c.csrfToken
			c.mu.Unlock()
			if requireCSRFRotation && !hasFreshCSRF(currentCSRF, rejectedCSRF...) {
				return c.refreshAuthLocked(ctx, attempt)
			}
			return nil
		}
		if isTransientSessionCheckError(err) {
			return err
		}
		if !IsAuthError(err) || hasAPIErrorCode(err, errCodeInvalidAPIToken) {
			return c.refreshAuthLocked(ctx, attempt)
		}
		if single, _ := ctx.Value(singleAuthRefreshContextKey{}).(bool); single || attempt >= len(authRefreshRetryDelays) {
			return err
		}
		if err := sleepContext(ctx, authRefreshRetryDelays[attempt]); err != nil {
			return err
		}
	}
}

func isTransientSessionCheckError(err error) bool {
	var reqErr *requestError
	if errors.As(err, &reqErr) {
		return true
	}
	var apiErr *Error
	return errors.As(err, &apiErr) &&
		(apiErr.StatusCode == http.StatusTooManyRequests || apiErr.StatusCode >= http.StatusInternalServerError)
}

func hasFreshCSRF(current string, rejected ...string) bool {
	if current == "" {
		return false
	}
	for _, token := range rejected {
		if token != "" && current == token {
			return false
		}
	}
	return true
}

func sleepContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	select {
	case <-ctx.Done():
		timer.Stop()
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (c *Client) recoverAuthFailure(ctx context.Context, authErr error, mutating bool, failedGeneration uint64) error {
	failedCheckGen := c.currentSessionCheckGeneration()
	if err := c.lockAuthRefresh(ctx); err != nil {
		return err
	}
	defer c.unlockAuthRefresh()
	if c.currentAuthGeneration() != failedGeneration {
		return nil
	}
	if hasAPIErrorCode(authErr, errCodeInvalidAPIToken) {
		return c.refreshAuthLocked(ctx, 0)
	}
	var apiErr *Error
	if mutating && hasAPIErrorCode(authErr, errCodeCSRFMismatch) && errors.As(authErr, &apiErr) {
		if hasFreshCSRF(c.CSRFToken(), apiErr.requestCSRF, apiErr.responseCSRF) {
			return nil
		}
		return c.confirmSessionLocked(ctx, true, apiErr.requestCSRF, apiErr.responseCSRF)
	}
	if c.currentSessionCheckGeneration() != failedCheckGen {
		return nil
	}
	return c.confirmSessionLocked(ctx, false)
}

func (c *Client) currentAuthGeneration() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.authGeneration
}

func (c *Client) currentSessionCheckGeneration() uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.sessionCheckGen
}

func (c *Client) bootstrap(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.webBaseURL+"/messaging", nil)
	if err != nil {
		return err
	}
	c.setBrowserHeaders(req)
	resp, err := c.bootstrapHTTPClient().Do(req)
	if err != nil {
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		return &BootstrapError{Message: "Tumblr messaging page request failed", cause: err}
	}
	defer resp.Body.Close()
	if resp.Request != nil && resp.Request.URL != nil && isLoginPath(resp.Request.URL.Path) {
		return &BootstrapError{StatusCode: http.StatusUnauthorized, Message: "Tumblr session is not logged in", Auth: true}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errBody, errShape := readBootstrapError(resp.Body)
		return &BootstrapError{
			StatusCode:      resp.StatusCode,
			Message:         fmt.Sprintf("failed to load Tumblr messaging page: HTTP %d", resp.StatusCode),
			Body:            errBody,
			Auth:            resp.StatusCode == http.StatusUnauthorized,
			ResponseShape:   errShape,
			ResponseHeaders: shape.Keys(resp.Header),
		}
	}
	body, err := readLimitedBody(resp.Body, maxBootstrapPageBytes, "Tumblr messaging page")
	if err != nil {
		return err
	}
	if loggedOutRe.Match(body) {
		return &BootstrapError{StatusCode: http.StatusUnauthorized, Message: "Tumblr session is not logged in", Auth: true}
	}
	if err = c.bootstrapFromHTML(string(body)); err != nil {
		var bootstrapErr *BootstrapError
		if errors.As(err, &bootstrapErr) && len(bootstrapErr.ResponseHeaders) == 0 {
			bootstrapErr.ResponseHeaders = shape.Keys(resp.Header)
		}
		return err
	}
	return nil
}

func isLoginPath(rawPath string) bool {
	trimmed := strings.TrimRight(rawPath, "/")
	return trimmed == "/login" || strings.HasPrefix(trimmed, "/login/")
}

func (c *Client) bootstrapFromHTML(html string) error {
	apiURL := unescapeBootstrapValue(firstSubmatch(apiURLRe, html))
	rawAPIToken := unescapeBootstrapValue(firstSubmatch(apiTokenRe, html))
	apiToken := normalizeBearerToken(rawAPIToken)
	csrfToken := normalizeOptionalHeaderCredential(unescapeBootstrapValue(firstSubmatch(csrfTokenRe, html)))
	recaptchaSiteKey := strings.TrimSpace(unescapeBootstrapValue(firstSubmatch(recaptchaSiteKeyRe, html)))
	apiBaseURL := ""
	if apiURL != "" {
		normalized, err := normalizeBootstrapAPIURL(apiURL, c.webBaseURL)
		if err != nil {
			return err
		}
		apiBaseURL = normalized
	}
	if apiToken == "" {
		if strings.TrimSpace(rawAPIToken) != "" {
			return &BootstrapError{Message: "Tumblr messaging page included an invalid API token", Incomplete: true}
		}
		return &BootstrapError{Message: "Tumblr messaging page did not include an API token", Incomplete: true}
	}
	c.mu.Lock()
	if apiBaseURL != "" {
		c.apiBaseURL = apiBaseURL
	}
	c.apiToken = apiToken
	c.csrfToken = csrfToken
	if recaptchaSiteKey != "" {
		c.recaptchaSiteKey = recaptchaSiteKey
	}
	c.authGeneration++
	c.mu.Unlock()
	return nil
}

func normalizeBootstrapAPIURL(rawAPIURL, webBaseURL string) (string, error) {
	urlShape := sanitizeURLShape(rawAPIURL)
	webURL, err := url.Parse(strings.TrimRight(webBaseURL, "/"))
	if err != nil || webURL.Scheme == "" || webURL.Host == "" {
		return "", &BootstrapError{Message: "Tumblr messaging page included an invalid API URL", URLShape: urlShape}
	}
	parsed, err := url.Parse(strings.TrimSpace(rawAPIURL))
	if err != nil {
		return "", &BootstrapError{Message: "Tumblr messaging page included an invalid API URL", URLShape: urlShape}
	}
	parsed = webURL.ResolveReference(parsed)
	if parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.Opaque != "" {
		return "", &BootstrapError{Message: "Tumblr messaging page included an invalid API URL", URLShape: urlShape}
	}
	if isSameOrigin(parsed, webURL) || isTrustedTumblrAPIOrigin(parsed) {
		return strings.TrimRight(parsed.String(), "/"), nil
	}
	return "", &BootstrapError{Message: "Tumblr messaging page included an unsafe API URL", URLShape: urlShape}
}

func isSameOrigin(parsed, webURL *url.URL) bool {
	return parsed.Scheme == webURL.Scheme && strings.EqualFold(parsed.Host, webURL.Host)
}

func isTrustedTumblrAPIOrigin(parsed *url.URL) bool {
	if parsed.Scheme != "https" {
		return false
	}
	if port := parsed.Port(); port != "" && port != "443" {
		return false
	}
	switch strings.TrimSuffix(strings.ToLower(parsed.Hostname()), ".") {
	case "tumblr.com", "www.tumblr.com", "api.tumblr.com":
		return true
	default:
		return false
	}
}

func (c *Client) bootstrapHTTPClient() *http.Client {
	httpClient := c.httpClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	clone := *httpClient
	existingCheckRedirect := clone.CheckRedirect
	webBaseURL := c.webBaseURL
	clone.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if req == nil || req.URL == nil {
			return fmt.Errorf("tumblr web redirect URL is invalid")
		}
		if !isAllowedBootstrapRedirectURL(req.URL, webBaseURL) {
			return &ResponseShapeError{
				Message:  "tumblr web redirect URL is not allowed",
				URLShape: sanitizeURLShape(req.URL.String()),
			}
		}
		if existingCheckRedirect != nil {
			return existingCheckRedirect(req, via)
		}
		if len(via) >= 10 {
			return fmt.Errorf("stopped after 10 redirects")
		}
		return nil
	}
	return &clone
}

func isAllowedBootstrapRedirectURL(redirectURL *url.URL, webBaseURL string) bool {
	if redirectURL == nil || redirectURL.Scheme == "" || redirectURL.Host == "" || redirectURL.User != nil {
		return false
	}
	webURL, err := url.Parse(strings.TrimRight(webBaseURL, "/"))
	if err == nil && webURL.Scheme != "" && webURL.Host != "" && isSameOrigin(redirectURL, webURL) {
		return true
	}
	return isTrustedTumblrWebOrigin(redirectURL)
}

func isTrustedTumblrWebOrigin(parsed *url.URL) bool {
	if parsed.Scheme != "https" {
		return false
	}
	if port := parsed.Port(); port != "" && port != "443" {
		return false
	}
	switch strings.TrimSuffix(strings.ToLower(parsed.Hostname()), ".") {
	case "tumblr.com", "www.tumblr.com":
		return true
	default:
		return false
	}
}

func firstSubmatch(re *regexp.Regexp, input string) string {
	match := re.FindStringSubmatch(input)
	if len(match) < 2 {
		return ""
	}
	return match[1]
}

func unescapeBootstrapValue(value string) string {
	if value == "" {
		return ""
	}
	if unquoted, err := strconv.Unquote(`"` + value + `"`); err == nil {
		return unquoted
	}
	value = strings.ReplaceAll(value, `\/`, `/`)
	value = strings.ReplaceAll(value, `\u0026`, "&")
	return value
}

func (c *Client) CurrentUser(ctx context.Context) (*UserInfoResponse, error) {
	var response UserInfoResponse
	err := c.do(ctx, http.MethodGet, "/v2/user/info", url.Values{
		"fields[blogs]": []string{blogFields},
	}, nil, &response)
	if err != nil {
		return nil, err
	}
	if response.User != nil && len(response.Blogs) == 0 {
		response.Blogs = response.User.Blogs
	}
	return &response, nil
}

func readBootstrapError(body io.Reader) (string, []string) {
	data, _ := io.ReadAll(io.LimitReader(body, maxBootstrapErrorBodyBytes))
	return safeErrorBody(data), jsonBodyShape(data, 4)
}

func (c *Client) Logout(ctx context.Context) error {
	return c.doLogoutRequest(ctx, http.MethodDelete, "/v2/user/session", nil)
}

func (c *Client) doLogoutRequest(ctx context.Context, method, path string, body any) error {
	err := c.do(WithSingleAuthRefresh(ctx), method, path, nil, body, nil)
	if IsAuthError(err) && !hasAPIErrorCode(err, errCodeCSRFMismatch) && !hasAPIErrorCode(err, errCodeInvalidAPIToken) {
		return nil
	}
	return err
}

func (c *Client) GetBlogInfo(ctx context.Context, blogName string) (*BlogInfoResponse, error) {
	normalized, err := requireIdentifierValue(NormalizeBlogName(blogName), "blog name")
	if err != nil {
		return nil, err
	}
	var response BlogInfoResponse
	err = c.do(ctx, http.MethodGet, "/v2/blog/"+url.PathEscape(normalized)+"/info", url.Values{
		"fields[blogs]": []string{blogFields},
	}, nil, &response)
	return &response, err
}

func (c *Client) ListConversations(ctx context.Context, selectedBlogUUID string, limit int) (*ConversationListResponse, error) {
	return c.ListConversationsBefore(ctx, selectedBlogUUID, limit, "")
}

func (c *Client) ListConversationsBefore(ctx context.Context, selectedBlogUUID string, limit int, before string) (*ConversationListResponse, error) {
	selectedBlogUUID, err := requireIdentifierValue(selectedBlogUUID, "selected blog UUID")
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(before) != "" {
		before, err = requireIdentifierValue(before, "pagination cursor")
		if err != nil {
			return nil, err
		}
	}
	query := url.Values{
		"participant":   []string{selectedBlogUUID},
		"fields[blogs]": []string{conversationBlogFields},
	}
	if limit := cappedRequestLimit(limit); limit > 0 {
		query.Set("limit", fmt.Sprintf("%d", limit))
	}
	if before != "" {
		query.Set("before", before)
	}
	var response ConversationListResponse
	err = c.do(ctx, http.MethodGet, "/v2/conversations", query, nil, &response)
	return &response, err
}

func (c *Client) GetParticipantSuggestions(ctx context.Context, forBlogName string, limit int) (*ParticipantSuggestionsResponse, error) {
	return c.SearchParticipantSuggestions(ctx, forBlogName, "", limit)
}

func (c *Client) SearchParticipantSuggestions(ctx context.Context, forBlogName, searchQuery string, limit int) (*ParticipantSuggestionsResponse, error) {
	participant, err := requireIdentifierValue(NormalizeBlogName(forBlogName), "participant blog name")
	if err != nil {
		return nil, err
	}
	query := url.Values{
		"participant":   []string{participant},
		"fields[blogs]": []string{suggestionBlogFields},
	}
	if searchQuery = strings.TrimSpace(searchQuery); searchQuery != "" {
		query.Set("q", searchQuery)
	}
	if limit := cappedRequestLimit(limit); limit > 0 {
		query.Set("limit", fmt.Sprintf("%d", limit))
	}
	var response ParticipantSuggestionsResponse
	err = c.do(ctx, http.MethodGet, "/v2/conversations/participant_suggestions", query, nil, &response)
	return &response, err
}

func (c *Client) GetConversation(ctx context.Context, selectedBlogName, conversationID string, limit int) (*ConversationMessagesResponse, error) {
	return c.GetConversationBefore(ctx, selectedBlogName, conversationID, limit, "")
}

func (c *Client) GetConversationBefore(ctx context.Context, selectedBlogName, conversationID string, limit int, before string) (*ConversationMessagesResponse, error) {
	return c.getConversationMessages(ctx, selectedBlogName, conversationID, limit, before)
}

func (c *Client) getConversationMessages(ctx context.Context, selectedBlogName, conversationID string, limit int, before string) (*ConversationMessagesResponse, error) {
	selectedBlogName, err := requireIdentifierValue(selectedBlogName, "selected blog name")
	if err != nil {
		return nil, err
	}
	conversationID, err = requireIdentifierValue(conversationID, "conversation ID")
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(before) != "" {
		before, err = requireIdentifierValue(before, "pagination cursor")
		if err != nil {
			return nil, err
		}
	}
	query := url.Values{
		"participant":     []string{selectedBlogName},
		"conversation_id": []string{conversationID},
		"fields[blogs]":   []string{conversationBlogFields},
	}
	query.Set("preserve_last_read_ts", "true")
	if limit := cappedRequestLimit(limit); limit > 0 {
		query.Set("limit", fmt.Sprintf("%d", limit))
	}
	if before != "" {
		query.Set("before", before)
	}
	var response ConversationMessagesResponse
	err = c.do(ctx, http.MethodGet, "/v2/conversations/messages", query, nil, &response)
	return &response, err
}

func (c *Client) GetConversationByParticipants(ctx context.Context, selectedBlogName, otherParticipantName string, limit int) (*ConversationMessagesResponse, error) {
	selectedBlogName, err := requireIdentifierValue(NormalizeBlogName(selectedBlogName), "selected blog name")
	if err != nil {
		return nil, err
	}
	otherParticipantName, err = requireIdentifierValue(NormalizeBlogName(otherParticipantName), "other participant blog name")
	if err != nil {
		return nil, err
	}
	query := url.Values{
		"participant":     []string{selectedBlogName},
		"participants[0]": []string{selectedBlogName},
		"participants[1]": []string{otherParticipantName},
		"fields[blogs]":   []string{conversationBlogFields},
	}
	query.Set("preserve_last_read_ts", "true")
	if limit := cappedRequestLimit(limit); limit > 0 {
		query.Set("limit", fmt.Sprintf("%d", limit))
	}
	var response ConversationMessagesResponse
	err = c.do(ctx, http.MethodGet, "/v2/conversations/messages", query, nil, &response)
	return &response, err
}

func (c *Client) SendText(ctx context.Context, senderParticipantID, conversationID, text string) (*SendMessageResponse, error) {
	senderParticipantID, err := requireIdentifierValue(senderParticipantID, "sender participant ID")
	if err != nil {
		return nil, err
	}
	conversationID, err = requireIdentifierValue(conversationID, "conversation ID")
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(text) == "" {
		return nil, fmt.Errorf("message text is empty")
	}
	if utf8.RuneCountInString(text) > MaxMessageTextRunes {
		return nil, fmt.Errorf("message text is too long")
	}
	var response SendMessageResponse
	err = c.doMessageSend(ctx, url.Values{
		"fields[blogs]": []string{conversationBlogFields},
	}, SendMessageRequest{
		ConversationID: conversationID,
		Type:           MessageTypeText,
		Participant:    senderParticipantID,
		Message:        text,
	}, &response)
	if err == nil {
		err = validateSendResponseConversation(&response, conversationID)
	}
	return &response, classifySendResponseError(err)
}

func (c *Client) SendTextToParticipants(ctx context.Context, senderParticipantID string, participantIDs []string, text string) (*SendMessageResponse, error) {
	senderParticipantID, err := requireIdentifierValue(senderParticipantID, "sender participant ID")
	if err != nil {
		return nil, err
	}
	participantIDs, err = requireParticipantIDs(participantIDs)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(text) == "" {
		return nil, fmt.Errorf("message text is empty")
	}
	if utf8.RuneCountInString(text) > MaxMessageTextRunes {
		return nil, fmt.Errorf("message text is too long")
	}
	var response SendMessageResponse
	err = c.doMessageSend(ctx, url.Values{
		"fields[blogs]": []string{conversationBlogFields},
	}, SendMessageRequest{
		Participants: participantIDs,
		Type:         MessageTypeText,
		Participant:  senderParticipantID,
		Message:      text,
	}, &response)
	if err == nil {
		err = validateSendResponseParticipants(&response, participantIDs)
	}
	return &response, classifySendResponseError(err)
}

func (c *Client) SendImage(ctx context.Context, senderParticipantID, conversationID string, image ImageUpload) (*SendMessageResponse, error) {
	senderParticipantID, err := requireIdentifierValue(senderParticipantID, "sender participant ID")
	if err != nil {
		return nil, err
	}
	conversationID, err = requireIdentifierValue(conversationID, "conversation ID")
	if err != nil {
		return nil, err
	}
	image, err = requireImageUpload(image)
	if err != nil {
		return nil, err
	}
	var response SendMessageResponse
	err = c.doMessageSend(ctx, url.Values{
		"fields[blogs]": []string{conversationBlogFields},
	}, multipartFormData{
		Fields: map[string]string{
			"conversation_id": conversationID,
			"type":            MessageTypeImage,
			"participant":     senderParticipantID,
		},
		FileField:       "data",
		FileName:        image.FileName,
		FileContentType: image.ContentType,
		FileData:        image.Data,
	}, &response)
	if err == nil {
		err = validateSendResponseConversation(&response, conversationID)
	}
	return &response, classifySendResponseError(err)
}

func (c *Client) SendImageToParticipants(ctx context.Context, senderParticipantID string, participantIDs []string, image ImageUpload) (*SendMessageResponse, error) {
	senderParticipantID, err := requireIdentifierValue(senderParticipantID, "sender participant ID")
	if err != nil {
		return nil, err
	}
	participantIDs, err = requireParticipantIDs(participantIDs)
	if err != nil {
		return nil, err
	}
	image, err = requireImageUpload(image)
	if err != nil {
		return nil, err
	}
	var response SendMessageResponse
	err = c.doMessageSend(ctx, url.Values{
		"fields[blogs]": []string{conversationBlogFields},
	}, multipartFormData{
		Fields: map[string]string{
			"participants": strings.Join(participantIDs, ","),
			"type":         MessageTypeImage,
			"participant":  senderParticipantID,
		},
		FileField:       "data",
		FileName:        image.FileName,
		FileContentType: image.ContentType,
		FileData:        image.Data,
	}, &response)
	if err == nil {
		err = validateSendResponseParticipants(&response, participantIDs)
	}
	return &response, classifySendResponseError(err)
}

func (c *Client) SendSticker(ctx context.Context, senderParticipantID, conversationID, stickerID string) (*SendMessageResponse, error) {
	senderParticipantID, err := requireIdentifierValue(senderParticipantID, "sender participant ID")
	if err != nil {
		return nil, err
	}
	conversationID, err = requireIdentifierValue(conversationID, "conversation ID")
	if err != nil {
		return nil, err
	}
	stickerID, err = requireIdentifierValue(stickerID, "sticker ID")
	if err != nil {
		return nil, err
	}
	var response SendMessageResponse
	err = c.doMessageSend(ctx, url.Values{
		"fields[blogs]": []string{conversationBlogFields},
	}, SendMessageRequest{
		ConversationID: conversationID,
		Type:           MessageTypeSticker,
		Participant:    senderParticipantID,
		StickerID:      stickerID,
	}, &response)
	if err == nil {
		err = validateSendResponseConversation(&response, conversationID)
	}
	return &response, classifySendResponseError(err)
}

func (c *Client) SendStickerToParticipants(ctx context.Context, senderParticipantID string, participantIDs []string, stickerID string) (*SendMessageResponse, error) {
	senderParticipantID, err := requireIdentifierValue(senderParticipantID, "sender participant ID")
	if err != nil {
		return nil, err
	}
	participantIDs, err = requireParticipantIDs(participantIDs)
	if err != nil {
		return nil, err
	}
	stickerID, err = requireIdentifierValue(stickerID, "sticker ID")
	if err != nil {
		return nil, err
	}
	var response SendMessageResponse
	err = c.doMessageSend(ctx, url.Values{
		"fields[blogs]": []string{conversationBlogFields},
	}, SendMessageRequest{
		Participants: participantIDs,
		Type:         MessageTypeSticker,
		Participant:  senderParticipantID,
		StickerID:    stickerID,
	}, &response)
	if err == nil {
		err = validateSendResponseParticipants(&response, participantIDs)
	}
	return &response, classifySendResponseError(err)
}

func (c *Client) SendPostRef(ctx context.Context, senderParticipantID, conversationID string, post PostShare) (*SendMessageResponse, error) {
	senderParticipantID, err := requireIdentifierValue(senderParticipantID, "sender participant ID")
	if err != nil {
		return nil, err
	}
	conversationID, err = requireIdentifierValue(conversationID, "conversation ID")
	if err != nil {
		return nil, err
	}
	post, err = requirePostShare(post)
	if err != nil {
		return nil, err
	}
	var response SendMessageResponse
	err = c.doMessageSend(ctx, url.Values{
		"fields[blogs]": []string{conversationBlogFields},
	}, SendMessageRequest{
		ConversationID: conversationID,
		Type:           MessageTypePostRef,
		Participant:    senderParticipantID,
		Post:           post,
	}, &response)
	if err == nil {
		err = validateSendResponseConversation(&response, conversationID)
	}
	return &response, classifySendResponseError(err)
}

func (c *Client) SendPostRefToParticipants(ctx context.Context, senderParticipantID string, participantIDs []string, post PostShare) (*SendMessageResponse, error) {
	senderParticipantID, err := requireIdentifierValue(senderParticipantID, "sender participant ID")
	if err != nil {
		return nil, err
	}
	participantIDs, err = requireParticipantIDs(participantIDs)
	if err != nil {
		return nil, err
	}
	post, err = requirePostShare(post)
	if err != nil {
		return nil, err
	}
	var response SendMessageResponse
	err = c.doMessageSend(ctx, url.Values{
		"fields[blogs]": []string{conversationBlogFields},
	}, SendMessageRequest{
		Participants: participantIDs,
		Type:         MessageTypePostRef,
		Participant:  senderParticipantID,
		Post:         post,
	}, &response)
	if err == nil {
		err = validateSendResponseParticipants(&response, participantIDs)
	}
	return &response, classifySendResponseError(err)
}

func validateSendResponseConversation(response *SendMessageResponse, expectedConversationID string) error {
	if response == nil || response.Conversation == nil {
		return fmt.Errorf("send response conversation metadata is missing")
	}
	conversationID, err := requireIdentifierValue(response.Conversation.ID, "send response conversation ID")
	if err != nil {
		if len(response.RawShape) > 0 {
			return &ResponseShapeError{Message: err.Error(), ResponseShape: response.RawShape}
		}
		return err
	}
	if expectedConversationID != "" && conversationID != expectedConversationID {
		return fmt.Errorf("send response conversation ID did not match requested conversation ID")
	}
	return nil
}

func validateSendResponseParticipants(response *SendMessageResponse, expectedParticipantIDs []string) error {
	if err := validateSendResponseConversation(response, ""); err != nil {
		return err
	}
	actualParticipantIDs := make([]string, 0, len(response.Conversation.Participants))
	for _, participant := range response.Conversation.Participants {
		participantID, err := requireIdentifierValue(participant.UUID, "send response participant UUID")
		if err != nil {
			return err
		}
		actualParticipantIDs = append(actualParticipantIDs, participantID)
	}
	expectedParticipantIDs = append([]string(nil), expectedParticipantIDs...)
	sort.Strings(actualParticipantIDs)
	sort.Strings(expectedParticipantIDs)
	if len(actualParticipantIDs) != len(expectedParticipantIDs) {
		return fmt.Errorf("send response participants did not match requested participants")
	}
	for i := range actualParticipantIDs {
		if actualParticipantIDs[i] != expectedParticipantIDs[i] {
			return fmt.Errorf("send response participants did not match requested participants")
		}
	}
	return nil
}

func classifySendResponseError(err error) error {
	if err == nil {
		return nil
	}
	var sendErr *MessageSendError
	if errors.As(err, &sendErr) {
		return err
	}
	// At this point the POST returned a successful status, but its body did not
	// prove which conversation/message was accepted. Treat that as unknown.
	return &MessageSendError{Err: err, Definite: false}
}

func (c *Client) MarkConversationAsRead(ctx context.Context, selectedBlogName, conversationID string) error {
	selectedBlogName, err := requireIdentifierValue(selectedBlogName, "selected blog name")
	if err != nil {
		return err
	}
	conversationID, err = requireIdentifierValue(conversationID, "conversation ID")
	if err != nil {
		return err
	}
	return c.do(ctx, http.MethodPost, "/v2/conversations/mark_as_read", nil, map[string]string{
		"conversation_id": conversationID,
		"participant":     selectedBlogName,
	}, nil)
}

func (c *Client) DeleteConversation(ctx context.Context, selectedBlogName, conversationID string) error {
	selectedBlogName, err := requireIdentifierValue(selectedBlogName, "selected blog name")
	if err != nil {
		return err
	}
	conversationID, err = requireIdentifierValue(conversationID, "conversation ID")
	if err != nil {
		return err
	}
	query := url.Values{
		"conversation_id": []string{conversationID},
		"participant":     []string{selectedBlogName},
	}
	return c.do(ctx, http.MethodDelete, "/v2/conversations/messages", query, nil, nil)
}

func requireNonEmpty(value, fieldName string) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", fmt.Errorf("%s is empty", fieldName)
	}
	return value, nil
}

func cappedRequestLimit(limit int) int {
	if limit <= 0 {
		return 0
	}
	if limit > MaxRequestLimit {
		return MaxRequestLimit
	}
	return limit
}

func requireParticipantIDs(input []string) ([]string, error) {
	if len(input) < 2 {
		return nil, fmt.Errorf("participant IDs must include at least two participants")
	}
	output := make([]string, 0, len(input))
	seen := make(map[string]struct{}, len(input))
	for _, participantID := range input {
		participantID, err := requireIdentifierValue(participantID, "participant ID")
		if err != nil {
			return nil, err
		}
		if _, ok := seen[participantID]; ok {
			continue
		}
		seen[participantID] = struct{}{}
		output = append(output, participantID)
	}
	if len(output) < 2 {
		return nil, fmt.Errorf("participant IDs must include at least two distinct participants")
	}
	return output, nil
}

func requirePostShare(input PostShare) (PostShare, error) {
	postID, err := requireIdentifierValue(input.ID, "post ID")
	if err != nil {
		return PostShare{}, err
	}
	blogID, err := requireIdentifierValue(input.Blog, "post blog UUID")
	if err != nil {
		return PostShare{}, err
	}
	return PostShare{
		ID:   postID,
		Blog: blogID,
		Type: strings.TrimSpace(input.Type),
	}, nil
}

func requireImageUpload(input ImageUpload) (ImageUpload, error) {
	if len(input.Data) == 0 {
		return ImageUpload{}, fmt.Errorf("image data is empty")
	}
	contentType, err := SniffImageMIME(input.Data)
	if err != nil {
		return ImageUpload{}, err
	}
	if int64(len(input.Data)) > MaxUploadBytes(contentType) {
		return ImageUpload{}, fmt.Errorf("image data is too large")
	}
	if ImagePixelCount(input.Data) > MaxUploadPixels {
		return ImageUpload{}, fmt.Errorf("image has too many pixels")
	}
	return ImageUpload{
		Data:        append([]byte(nil), input.Data...),
		FileName:    cleanUploadFileName(input.FileName, contentType),
		ContentType: contentType,
	}, nil
}

func MaxUploadBytes(mimeType string) int64 {
	if mimeType == "image/gif" {
		return MaxGIFUploadBytes
	}
	return DefaultMaxUploadBytes
}

func cleanUploadFileName(fileName, contentType string) string {
	fileName = strings.TrimSpace(strings.ReplaceAll(fileName, "\\", "/"))
	if slash := strings.LastIndex(fileName, "/"); slash >= 0 {
		fileName = fileName[slash+1:]
	}
	fileName = strings.Map(func(r rune) rune {
		switch {
		case r == '/' || r == '\\':
			return '_'
		case unicode.IsControl(r):
			return -1
		default:
			return r
		}
	}, fileName)
	if strings.TrimSpace(fileName) != "" {
		extension := CanonicalImageExtension(contentType)
		baseName := strings.TrimSuffix(fileName, path.Ext(fileName))
		if strings.TrimSpace(baseName) == "" {
			baseName = "tumblr-image"
		}
		return baseName + extension
	}
	if extension := CanonicalImageExtension(contentType); extension != "" {
		return "tumblr-image" + extension
	}
	return "tumblr-image"
}

func requireIdentifierValue(value, fieldName string) (string, error) {
	value, err := requireNonEmpty(value, fieldName)
	if err != nil {
		return "", err
	}
	if containsSpaceOrControl(value) {
		return "", fmt.Errorf("%s is invalid", fieldName)
	}
	if utf8.RuneCountInString(value) > maxIdentifierRunes {
		return "", fmt.Errorf("%s is invalid", fieldName)
	}
	return value, nil
}

type multipartFormData struct {
	Fields          map[string]string
	FileField       string
	FileName        string
	FileContentType string
	FileData        []byte
}

func (m multipartFormData) reader() (io.Reader, string, error) {
	var buffer bytes.Buffer
	writer := multipart.NewWriter(&buffer)
	keys := make([]string, 0, len(m.Fields))
	for key := range m.Fields {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if err := writer.WriteField(key, m.Fields[key]); err != nil {
			return nil, "", err
		}
	}
	headers := make(textproto.MIMEHeader)
	headers.Set("Content-Disposition", fmt.Sprintf(`form-data; name="%s"; filename="%s"`, escapeMultipartQuotedString(m.FileField), escapeMultipartQuotedString(m.FileName)))
	headers.Set("Content-Type", m.FileContentType)
	part, err := writer.CreatePart(headers)
	if err != nil {
		return nil, "", err
	}
	if _, err = part.Write(m.FileData); err != nil {
		return nil, "", err
	}
	if err = writer.Close(); err != nil {
		return nil, "", err
	}
	return &buffer, writer.FormDataContentType(), nil
}

func escapeMultipartQuotedString(value string) string {
	value = strings.ReplaceAll(value, "\\", "\\\\")
	value = strings.ReplaceAll(value, `"`, `\"`)
	return value
}

func (c *Client) do(ctx context.Context, method, path string, query url.Values, body any, out any) error {
	mutating := isMutating(method)
	if c.needsBootstrap(mutating) {
		if err := c.bootstrapIfNeeded(ctx, mutating); err != nil {
			return err
		}
	}

	csrfRotatedRetried := false
	authRetried := false
	for {
		if mutating && !c.hasCSRFToken() {
			return fmt.Errorf("tumblr API CSRF token is missing")
		}
		requestGeneration := c.currentAuthGeneration()
		err := c.doOnce(ctx, method, path, query, body, out)
		if !IsSessionInvalid(err) {
			return err
		}
		var apiErr *Error
		if mutating && !csrfRotatedRetried && hasAPIErrorCode(err, errCodeCSRFMismatch) && errors.As(err, &apiErr) && apiErr.csrfRotated {
			csrfRotatedRetried = true
			continue
		}
		if authRetried {
			return err
		}
		authRetried = true
		authErr := err
		if refreshErr := c.recoverAuthFailure(ctx, err, mutating, requestGeneration); refreshErr != nil {
			return fmt.Errorf("tumblr API %s returned %v; authentication refresh failed: %w", method, authErr, refreshErr)
		}
	}
}

// doMessageSend disables redirects and transient retries. It only retries
// when Tumblr definitively rejected the previous request for expired
// credentials and the session was confirmed or refreshed.
func (c *Client) doMessageSend(ctx context.Context, query url.Values, body any, out any) error {
	if c.needsBootstrap(true) {
		if err := c.bootstrapIfNeeded(ctx, true); err != nil {
			return &MessageSendError{Err: err, Definite: true}
		}
	}
	if !c.hasCSRFToken() {
		return &MessageSendError{Err: fmt.Errorf("tumblr API CSRF token is missing"), Definite: true}
	}
	csrfRotatedRetried := false
	authRetried := false
	for {
		requestGeneration := c.currentAuthGeneration()
		err := c.doOnceWithRedirectPolicy(
			ctx,
			http.MethodPost,
			"/v2/conversations/messages",
			query,
			body,
			out,
			false,
		)
		if err == nil {
			return nil
		}
		definite := isDefiniteMessageRejection(err)
		sendErr := &MessageSendError{Err: err, Definite: definite}
		if !definite || !IsSessionInvalid(err) {
			return sendErr
		}
		var apiErr *Error
		if !csrfRotatedRetried && hasAPIErrorCode(err, errCodeCSRFMismatch) && errors.As(err, &apiErr) && apiErr.csrfRotated && c.hasCSRFToken() {
			csrfRotatedRetried = true
			continue
		}
		if authRetried {
			return sendErr
		}
		authRetried = true
		if refreshErr := c.recoverAuthFailure(ctx, err, true, requestGeneration); refreshErr != nil {
			sendErr.authRefreshError = fmt.Errorf("refresh Tumblr authentication after rejected message: %w", refreshErr)
			return sendErr
		}
		if !c.hasCSRFToken() {
			sendErr.authRefreshError = errors.New("refresh Tumblr authentication after rejected message: CSRF token is missing")
			return sendErr
		}
	}
}

func isDefiniteMessageRejection(err error) bool {
	var apiErr *Error
	return errors.As(err, &apiErr) &&
		apiErr.StatusCode >= http.StatusBadRequest && apiErr.StatusCode < http.StatusInternalServerError
}

func (c *Client) doOnce(ctx context.Context, method, path string, query url.Values, body any, out any) error {
	return c.doOnceWithRedirectPolicy(ctx, method, path, query, body, out, true)
}

func (c *Client) doOnceWithRedirectPolicy(ctx context.Context, method, path string, query url.Values, body any, out any, allowRedirects bool) error {
	c.mu.RLock()
	apiBaseURL := c.apiBaseURL
	c.mu.RUnlock()
	requestURL, err := url.Parse(apiBaseURL + path)
	if err != nil {
		return err
	}
	values := requestURL.Query()
	for key, vals := range query {
		for _, val := range vals {
			values.Add(key, val)
		}
	}
	requestURL.RawQuery = values.Encode()

	var reader io.Reader
	contentType := ""
	if body != nil {
		switch typed := body.(type) {
		case multipartFormData:
			reader, contentType, err = typed.reader()
			if err != nil {
				return err
			}
		default:
			data, err := json.Marshal(body)
			if err != nil {
				return err
			}
			reader = bytes.NewReader(data)
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, requestURL.String(), reader)
	if err != nil {
		return err
	}
	if !allowRedirects {
		// NewRequest makes byte buffers replayable through GetBody. Clearing it
		// prevents the HTTP/2 transport from resubmitting a message body after an
		// ambiguous stream failure.
		req.GetBody = nil
	}
	c.setAPIHeaders(req, path, body != nil)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	httpClient := c.apiHTTPClient(apiBaseURL)
	if _, ok := body.(multipartFormData); ok {
		httpClient.Timeout = max(httpClient.Timeout, messageUploadTimeout)
	}
	if !allowRedirects {
		httpClient.CheckRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		if resp != nil && resp.Body != nil {
			resp.Body.Close()
		}
		return &requestError{message: "tumblr API request failed", cause: err}
	}
	defer resp.Body.Close()
	requestCSRF := req.Header.Get("X-CSRF")
	csrf := responseCSRFToken(resp.Header)

	if resp.Request != nil && resp.Request.URL != nil && isLoginPath(resp.Request.URL.Path) {
		return &Error{
			StatusCode:   http.StatusUnauthorized,
			Status:       "Tumblr session is not logged in",
			requestCSRF:  requestCSRF,
			responseCSRF: csrf,
		}
	}
	responseBody, err := readLimitedBody(resp.Body, maxAPIResponseBytes, "Tumblr API response")
	if err != nil {
		if resp.StatusCode >= http.StatusBadRequest {
			return &Error{
				StatusCode:   resp.StatusCode,
				Status:       safeErrorDetail(resp.Status),
				requestCSRF:  requestCSRF,
				responseCSRF: csrf,
			}
		}
		return err
	}

	var envelope struct {
		Meta            APIMeta         `json:"meta"`
		Response        json.RawMessage `json:"response"`
		Errors          []APIError      `json:"errors"`
		ErrorCode       string          `json:"error"`
		CaptchaRequired bool            `json:"captchaRequired"`
	}
	if len(responseBody) > 0 {
		if err = json.Unmarshal(responseBody, &envelope); err != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return &ResponseShapeError{
				Message:         "failed to parse Tumblr API envelope",
				Cause:           err,
				ResponseShape:   shape.JSON(responseBody, 4),
				ResponseHeaders: shape.Keys(resp.Header),
			}
		}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		errorCode := strings.TrimSpace(envelope.ErrorCode)
		var responseShape, responseHeaders []string
		if (len(envelope.Errors) == 0 && resp.StatusCode != http.StatusNotFound) || !isKnownLoginErrorCode(errorCode) {
			responseShape = jsonBodyShape(responseBody, 4)
		}
		if len(envelope.Errors) == 0 && resp.StatusCode != http.StatusNotFound {
			responseHeaders = shape.Keys(resp.Header)
		}
		apiErr := &Error{
			StatusCode:      resp.StatusCode,
			Status:          safeErrorDetail(resp.Status),
			Errors:          safeAPIErrors(envelope.Errors),
			Body:            safeErrorBody(responseBody),
			ErrorCode:       errorCode,
			CaptchaRequired: envelope.CaptchaRequired,
			ResponseShape:   responseShape,
			ResponseHeaders: responseHeaders,
			requestCSRF:     requestCSRF,
			responseCSRF:    csrf,
		}
		c.applyErrorCSRF(apiErr, path, requestCSRF, csrf)
		return apiErr
	}
	if envelope.Meta.Status != 0 && (envelope.Meta.Status < 200 || envelope.Meta.Status >= 300) {
		errorCode := strings.TrimSpace(envelope.ErrorCode)
		var responseShape, responseHeaders []string
		if (len(envelope.Errors) == 0 && envelope.Meta.Status != http.StatusNotFound) || !isKnownLoginErrorCode(errorCode) {
			responseShape = jsonBodyShape(responseBody, 4)
		}
		if len(envelope.Errors) == 0 && envelope.Meta.Status != http.StatusNotFound {
			responseHeaders = shape.Keys(resp.Header)
		}
		apiErr := &Error{
			StatusCode:      envelope.Meta.Status,
			Status:          safeAPIMetaStatus(envelope.Meta.Status, envelope.Meta.Msg),
			Errors:          safeAPIErrors(envelope.Errors),
			Body:            safeErrorBody(responseBody),
			ErrorCode:       errorCode,
			CaptchaRequired: envelope.CaptchaRequired,
			ResponseShape:   responseShape,
			ResponseHeaders: responseHeaders,
			requestCSRF:     requestCSRF,
			responseCSRF:    csrf,
		}
		c.applyErrorCSRF(apiErr, path, requestCSRF, csrf)
		return apiErr
	}
	if csrf != "" {
		c.setCSRFToken(csrf)
	}
	if out == nil {
		return nil
	}
	if len(envelope.Response) == 0 || bytes.Equal(bytes.TrimSpace(envelope.Response), []byte("null")) {
		return &ResponseShapeError{
			Message:         "tumblr api response is missing response data",
			ResponseShape:   shape.JSON(responseBody, 4),
			ResponseHeaders: shape.Keys(resp.Header),
		}
	}
	if err = json.Unmarshal(envelope.Response, out); err != nil {
		var shapeErr *ResponseShapeError
		if errors.As(err, &shapeErr) {
			return fmt.Errorf("failed to parse Tumblr response: %w", err)
		}
		return &ResponseShapeError{
			Message:       "failed to parse Tumblr response",
			Cause:         err,
			ResponseShape: shape.JSON(envelope.Response, 6),
		}
	}
	return nil
}

func (c *Client) applyErrorCSRF(apiErr *Error, apiPath, requestCSRF, csrf string) {
	if csrf == "" || csrf == requestCSRF {
		return
	}
	if !apiErr.IsSessionInvalid() {
		c.setCSRFToken(csrf)
		return
	}
	if apiPath == "/v2/oauth2/token" || (hasAPIErrorCode(apiErr, errCodeCSRFMismatch) && !hasAPIErrorCode(apiErr, errCodeInvalidAPIToken)) {
		c.setCSRFToken(csrf)
		apiErr.csrfRotated = true
	}
}

func (c *Client) setCSRFToken(csrf string) {
	c.mu.Lock()
	c.csrfToken = csrf
	c.mu.Unlock()
}

func responseCSRFToken(headers http.Header) string {
	if csrf := normalizeOptionalHeaderCredential(headers.Get("X-CSRF")); csrf != "" {
		return csrf
	}
	return normalizeOptionalHeaderCredential(headers.Get("X-CSRF-Token"))
}

func (c *Client) apiHTTPClient(apiBaseURL string) *http.Client {
	httpClient := c.httpClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	clone := *httpClient
	existingCheckRedirect := clone.CheckRedirect
	clone.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if req == nil || req.URL == nil {
			return fmt.Errorf("tumblr API redirect URL is invalid")
		}
		if !isAllowedAPIRedirectURL(req.URL, apiBaseURL) {
			return &ResponseShapeError{
				Message:  "tumblr API redirect URL is not allowed",
				URLShape: sanitizeURLShape(req.URL.String()),
			}
		}
		if existingCheckRedirect != nil {
			return existingCheckRedirect(req, via)
		}
		if len(via) >= 10 {
			return fmt.Errorf("stopped after 10 redirects")
		}
		return nil
	}
	return &clone
}

func isAllowedAPIRedirectURL(redirectURL *url.URL, apiBaseURL string) bool {
	if redirectURL == nil || redirectURL.Scheme == "" || redirectURL.Host == "" || redirectURL.User != nil {
		return false
	}
	apiURL, err := url.Parse(strings.TrimRight(apiBaseURL, "/"))
	if err == nil && apiURL.Scheme != "" && apiURL.Host != "" && isSameOrigin(redirectURL, apiURL) {
		return true
	}
	return isTrustedTumblrAPIOrigin(redirectURL)
}

func readLimitedBody(reader io.Reader, maxBytes int64, description string) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(reader, maxBytes+1))
	if err != nil {
		return nil, &requestError{message: fmt.Sprintf("failed to read %s", description), cause: err}
	}
	if int64(len(body)) > maxBytes {
		return nil, fmt.Errorf("%s is too large", description)
	}
	return body, nil
}

func (c *Client) setBrowserHeaders(req *http.Request) {
	req.Header.Set("User-Agent", c.userAgent)
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
}

func (c *Client) setAPIHeaders(req *http.Request, apiPath string, hasBody bool) {
	c.mu.RLock()
	apiToken := c.apiToken
	csrfToken := c.csrfToken
	apiVersion := c.apiVersion
	c.mu.RUnlock()
	userAgent := c.userAgent
	if apiPath != "/v2/oauth2/token" {
		userAgent += " Beeper-Tumblr/1.0"
	}
	req.Header.Set("User-Agent", userAgent)
	req.Header.Set("Authorization", "Bearer "+apiToken)
	req.Header.Set("Accept", "application/json;format=camelcase")
	if apiVersion != "" {
		req.Header.Set("X-Version", apiVersion)
	}
	if hasBody {
		req.Header.Set("Content-Type", "application/json; charset=utf8")
	}
	if csrfToken != "" && isMutating(req.Method) {
		req.Header.Set("X-CSRF", csrfToken)
	}
}

func isMutating(method string) bool {
	switch method {
	case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
		return true
	default:
		return false
	}
}
