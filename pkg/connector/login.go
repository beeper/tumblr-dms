package connector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"

	"go.mau.fi/util/l10n"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"

	"github.com/beeper/tumblr-dms/pkg/tumblr"
	"github.com/beeper/tumblr-dms/pkg/tumblrid"
)

const (
	loginFlowPassword = "password"
	loginFlowCookies  = "cookies"
	loginFlowBrowser  = "browser"
	loginFlowGoogle   = "google"
	loginFlowApple    = "apple"

	loginStepIDCredentials         = "com.ifixrobots.tumblr_dms.login.credentials"
	loginStepIDTwoFactor           = "com.ifixrobots.tumblr_dms.login.two_factor"
	loginStepIDBrowserVerification = "com.ifixrobots.tumblr_dms.login.browser_verification"
	loginStepIDBlog                = "com.ifixrobots.tumblr_dms.login.blog"
	loginStepIDCookies             = "com.ifixrobots.tumblr_dms.login.cookies"
	loginStepIDComplete            = "com.ifixrobots.tumblr_dms.login.complete"

	loginFieldIdentifier = "identifier"
	loginFieldPassword   = "password"
	loginFieldTwoFactor  = "two_factor"
	loginFieldBlackbox   = "blackbox_session_id"
	loginFieldUserAgent  = "browser_user_agent"
	loginFieldBlog       = "blog"

	tumblrExtractJSSession = `
new Promise(resolve => {
	const readJSONString = value => {
		if (!value) return ""
		try {
			return JSON.parse('"' + value + '"')
		} catch {
			return value
		}
	}
	const extract = () => {
		const html = document.documentElement?.innerHTML || ""
		const out = {}
		const cookieHeader = document.cookie || ""
		if (cookieHeader) out.cookie_header = cookieHeader
		const apiToken = readJSONString(html.match(/"API_TOKEN"\s*:\s*"([^"]+)"/)?.[1])
		if (apiToken) out.api_token = apiToken
		const csrfToken = readJSONString(html.match(/"csrfToken"\s*:\s*"([^"]*)"/)?.[1])
		if (csrfToken) out.csrf_token = csrfToken
		return out.cookie_header || out.api_token ? out : null
	}
	const existing = extract()
	if (existing) {
		resolve(existing)
		return
	}
	const started = Date.now()
	const timer = setInterval(() => {
		const next = extract()
		if (next || Date.now() - started > 30000) {
			clearInterval(timer)
			resolve(next)
		}
	}, 250)
})
`
)

var tumblrBrowserSessionCookieFields = []bridgev2.LoginCookieField{
	{
		ID:       "pfu",
		Required: false,
		Sources:  tumblrCookieSources("pfu"),
	},
	{
		ID:       "sid",
		Required: false,
		Sources:  tumblrCookieSources("sid"),
	},
	{
		ID:       "logged_in",
		Required: false,
		Sources:  tumblrCookieSources("logged_in"),
	},
	{
		ID:       "tmgioct",
		Required: false,
		Sources:  tumblrCookieSources("tmgioct"),
	},
}

var tumblrLoginEmailPattern = regexp.MustCompile(`^[^@\s]+@[^@\s]+\.[^@\s]+$`)

func tumblrCookieSources(name string) []bridgev2.LoginCookieFieldSource {
	return []bridgev2.LoginCookieFieldSource{{
		Type: bridgev2.LoginCookieTypeCookie,
		Name: name,
	}}
}

type TumblrLogin struct {
	User    *bridgev2.User
	tc      *TumblrConnector
	flow    string
	browser bool
	// Tumblr's /auth/<provider> path for the Google and Apple flows, which open the provider's
	// sign-in page directly instead of tumblr.com/login.
	ssoProvider string
	override    *bridgev2.UserLogin
	transport   http.RoundTripper

	step             string
	client           *tumblr.Client
	userInfo         *tumblr.UserInfoResponse
	blogs            map[string]tumblr.Blog
	blogOptions      []string
	identifier       string
	password         string
	twoFactor        string
	browserUserAgent string
	browserAttempt   uint64

	passwordRejections int
}

var tumblrReauthLocks sync.Map

var errSelectedBlogCannotMessage = errors.New("selected tumblr blog cannot use private messages")
var errSelectedBlogUnavailable = errors.New("selected tumblr blog is not available in the current account")

func lockTumblrReauthentication(loginID networkid.UserLoginID) func() {
	lockValue, _ := tumblrReauthLocks.LoadOrStore(loginID, &sync.Mutex{})
	lock := lockValue.(*sync.Mutex)
	lock.Lock()
	return lock.Unlock
}

var _ bridgev2.LoginProcessCookies = (*TumblrLogin)(nil)
var _ bridgev2.LoginProcessUserInput = (*TumblrLogin)(nil)
var _ bridgev2.LoginProcessWithOverride = (*TumblrLogin)(nil)
var _ bridgev2.LoginProcessWithParams = (*TumblrLogin)(nil)

func (tc *TumblrConnector) GetLoginFlows() []bridgev2.LoginFlow {
	return []bridgev2.LoginFlow{
		{
			Name:        msgFlowPasswordName.Message(),
			Description: msgFlowPasswordDescription.Message(),
			ID:          loginFlowPassword,
		},
		{
			Name:        msgFlowBrowserName.Message(),
			Description: msgFlowBrowserDescription.Message(),
			ID:          loginFlowBrowser,
		},
		{
			Name:        msgFlowGoogleName.Message(),
			Description: msgFlowGoogleDescription.Message(),
			ID:          loginFlowGoogle,
		},
		{
			Name:        msgFlowAppleName.Message(),
			Description: msgFlowAppleDescription.Message(),
			ID:          loginFlowApple,
		},
	}
}

func (tc *TumblrConnector) CreateLogin(_ context.Context, user *bridgev2.User, flowID string) (bridgev2.LoginProcess, error) {
	if flowID == "" {
		flowID = loginFlowPassword
	}
	var ssoProvider string
	switch flowID {
	case loginFlowGoogle:
		ssoProvider = "google"
	case loginFlowApple:
		ssoProvider = "apple"
	}
	browser := flowID == loginFlowBrowser || ssoProvider != ""
	if browser {
		flowID = loginFlowCookies
	}
	if flowID != loginFlowPassword && flowID != loginFlowCookies {
		return nil, bridgev2.ErrInvalidLoginFlowID
	}
	if tc == nil {
		return nil, fmt.Errorf("tumblr connector is missing")
	}
	if user == nil {
		return nil, fmt.Errorf("matrix user is required to start tumblr login")
	}
	return &TumblrLogin{User: user, tc: tc, flow: flowID, browser: browser, ssoProvider: ssoProvider}, nil
}

func (tl *TumblrLogin) Start(ctx context.Context) (*bridgev2.LoginStep, error) {
	return tl.StartWithParams(ctx, bridgev2.LoginStartParams{})
}

func (tl *TumblrLogin) StartWithOverride(ctx context.Context, override *bridgev2.UserLogin) (*bridgev2.LoginStep, error) {
	if override == nil {
		return nil, fmt.Errorf("tumblr login to reconnect is missing")
	}
	return tl.StartWithParams(ctx, bridgev2.LoginStartParams{Override: override})
}

func (tl *TumblrLogin) StartWithParams(_ context.Context, params bridgev2.LoginStartParams) (*bridgev2.LoginStep, error) {
	if err := tl.validateConnector(); err != nil {
		return nil, err
	}
	if params.Override != nil && params.Override.UserLogin == nil {
		return nil, fmt.Errorf("tumblr login to reconnect is missing")
	}
	if params.Override != nil && (tl.User == nil || params.Override.UserMXID != tl.User.MXID) {
		return nil, fmt.Errorf("tumblr login does not belong to this matrix user")
	}
	tl.reset()
	tl.override = params.Override
	tl.transport = params.HTTP
	if tl.User != nil {
		tl.User.Log.Debug().Bool("client_http", tl.transport != nil).Msg("Starting Tumblr login flow")
	}
	if tl.override == nil {
		if tl.flow == loginFlowPassword {
			return tl.credentialsStep(msgStepCredentialsInstructions.Message()), nil
		}
		if tl.ssoProvider != "" {
			return tl.cookieStep(tl.ssoInstructions()), nil
		}
		return tl.cookieStep(msgStepSignInInstructions.Message()), nil
	}
	instructions := msgStepReconnectBlogInstructions.Message()
	if strings.TrimSpace(tl.override.RemoteName) != "" {
		instructions = msgStepReconnectInstructions.Render(l10n.Params{
			"blog": "@" + strings.TrimPrefix(strings.TrimSpace(tl.override.RemoteName), "@"),
		})
	}
	if tl.flow == loginFlowPassword {
		return tl.credentialsStep(instructions), nil
	}
	return tl.cookieStep(instructions), nil
}

func (tl *TumblrLogin) reset() {
	tl.step = ""
	tl.clearPendingAuthentication()
	tl.browserAttempt = 0
	tl.passwordRejections = 0
	tl.override = nil
	tl.transport = nil
}

func (tl *TumblrLogin) newLoginHTTPClient() *http.Client {
	client := tl.tc.newHTTPClient()
	if tl.transport != nil {
		client.Transport = tl.transport
	}
	return client
}

func (tl *TumblrLogin) clearPendingAuthentication() {
	tl.client = nil
	tl.userInfo = nil
	tl.blogs = nil
	tl.blogOptions = nil
	tl.identifier = ""
	tl.password = ""
	tl.twoFactor = ""
	tl.browserUserAgent = ""
}

func (tl *TumblrLogin) clientHTTPRetryStep() *bridgev2.LoginStep {
	retryCookies := tl.step == loginStepIDCookies || tl.flow == loginFlowCookies
	tl.clearPendingAuthentication()
	if retryCookies {
		return tl.cookieStep(msgStepRequestFailedInstructions.Message())
	}
	return tl.credentialsStep(msgStepRequestFailedInstructions.Message())
}

func tumblrClientHTTPError(err error) bool {
	for err != nil {
		if strings.HasPrefix(err.Error(), "error from client: ") {
			return true
		}
		err = errors.Unwrap(err)
	}
	return false
}

func (tl *TumblrLogin) credentialsStep(instructions l10n.Message) *bridgev2.LoginStep {
	tl.step = loginStepIDCredentials
	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeUserInput,
		StepID:       loginStepIDCredentials,
		Instructions: instructions,
		UserInputParams: &bridgev2.LoginUserInputParams{Fields: []bridgev2.LoginInputDataField{
			{
				Type:           bridgev2.LoginInputFieldTypeEmail,
				ID:             loginFieldIdentifier,
				Name:           msgFieldEmailName.Message(),
				Pattern:        tumblrLoginEmailPattern.String(),
				AutofillDomain: "tumblr.com",
			},
			{
				Type:           bridgev2.LoginInputFieldTypePassword,
				ID:             loginFieldPassword,
				Name:           msgFieldPasswordName.Message(),
				AutofillDomain: "tumblr.com",
			},
		}},
	}
}

func (tl *TumblrLogin) twoFactorStep(instructions l10n.Message) *bridgev2.LoginStep {
	tl.step = loginStepIDTwoFactor
	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeUserInput,
		StepID:       loginStepIDTwoFactor,
		Instructions: instructions,
		UserInputParams: &bridgev2.LoginUserInputParams{Fields: []bridgev2.LoginInputDataField{
			{
				Type:           bridgev2.LoginInputFieldType2FACode,
				ID:             loginFieldTwoFactor,
				Name:           msgFieldTwoFactorName.Message(),
				AutofillDomain: "tumblr.com",
			},
		}},
	}
}

func (tl *TumblrLogin) browserVerificationStep(instructions l10n.Message) *bridgev2.LoginStep {
	tl.browserAttempt++
	attempt := tl.browserAttempt
	fields := []bridgev2.LoginCookieField{
		{
			ID:       loginFieldBlackbox,
			Required: true,
			Sources: []bridgev2.LoginCookieFieldSource{{
				Type: bridgev2.LoginCookieTypeSpecial,
				Name: loginFieldBlackbox,
			}},
		},
		tumblrBrowserUserAgentField(),
	}
	urlFragment := fmt.Sprintf("beeper-native-login-blackbox-%d", attempt)
	tl.step = loginStepIDBrowserVerification
	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeCookies,
		StepID:       loginStepIDBrowserVerification,
		Instructions: instructions,
		CookiesParams: &bridgev2.LoginCookiesParams{
			URL:       "https://www.tumblr.com/login#" + urlFragment,
			Hidden:    true,
			ExtractJS: tumblrBrowserVerificationExtractionJS(attempt),
			Fields:    fields,
		},
	}
}

func tumblrBrowserUserAgentField() bridgev2.LoginCookieField {
	return bridgev2.LoginCookieField{
		ID:       loginFieldUserAgent,
		Required: true,
		Pattern:  `^[^\r\n]{1,1024}$`,
		Sources: []bridgev2.LoginCookieFieldSource{{
			Type:            bridgev2.LoginCookieTypeRequestHeader,
			Name:            "user-agent",
			RequestURLRegex: `^https://www\.tumblr\.com/`,
		}},
	}
}

func tumblrBrowserVerificationExtractionJS(attempt uint64) string {
	return fmt.Sprintf(`new Promise((resolve, reject) => {
	const attempt = %d
	if (window.__mautrixTumblrVerificationAttempt === attempt && window.__mautrixTumblrVerificationPromise) {
		window.__mautrixTumblrVerificationPromise.then(resolve, reject)
		return
	}
	window.__mautrixTumblrVerificationAttempt = attempt
	window.__mautrixTumblrVerificationPromise = (async () => {
		const collectBlackbox = async () => {
			const deadline = Date.now() + 6000
			while (!(window.Blackbox && window.Blackbox.initialized === true)) {
				if (Date.now() >= deadline) {
					throw new Error('Tumblr browser verification did not initialize')
				}
				await new Promise(resolve => setTimeout(resolve, 100))
			}
			if (window.__mautrixTumblrBlackboxConsumed && typeof window.Blackbox.reset === 'function') {
				await Promise.race([
					window.Blackbox.reset(),
					new Promise(resolve => setTimeout(resolve, 6000)),
				])
			}
			const result = await Promise.race([
				window.Blackbox.collect(),
				new Promise(resolve => setTimeout(() => resolve(undefined), 6000)),
			])
			const sessionID = typeof result?.sessionId === 'string' ? result.sessionId.trim() : ''
			if (!sessionID) throw new Error('Tumblr browser verification returned an empty session')
			window.__mautrixTumblrBlackboxConsumed = true
			return sessionID
		}

		const empty = { blackbox_session_id: '' }
		try {
			return { blackbox_session_id: await collectBlackbox() }
		} catch {
			return empty
		}
	})()
	window.__mautrixTumblrVerificationPromise.then(resolve, reject)
})`, attempt)
}

func (tl *TumblrLogin) blogStep(instructions l10n.Message) *bridgev2.LoginStep {
	tl.step = loginStepIDBlog
	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeUserInput,
		StepID:       loginStepIDBlog,
		Instructions: instructions,
		UserInputParams: &bridgev2.LoginUserInputParams{Fields: []bridgev2.LoginInputDataField{
			{
				Type:    bridgev2.LoginInputFieldTypeSelect,
				ID:      loginFieldBlog,
				Name:    msgFieldBlogName.Message(),
				Options: bridgev2.UnlocalizedOptions(tl.blogOptions...),
			},
		}},
	}
}

func (tl *TumblrLogin) cookieStep(instructions l10n.Message) *bridgev2.LoginStep {
	tl.step = loginStepIDCookies
	fields := []bridgev2.LoginCookieField{
		{
			ID:       "cookie_header",
			Required: true,
			Sources: []bridgev2.LoginCookieFieldSource{
				{Type: bridgev2.LoginCookieTypeRequestHeader, Name: "Cookie", RequestURLRegex: `^https://www\.tumblr\.com/.*`},
				{Type: bridgev2.LoginCookieTypeSpecial, Name: "com.ifixrobots.tumblr_dms.cookie_header"},
			},
		},
	}
	fields = append(fields, tumblrBrowserSessionCookieFields...)
	if tl.browser {
		// SSO lands on /messages straight from a full-page redirect, before any
		// logged-in request is seen, so wait for the session cookie itself.
		for i := range fields {
			if fields[i].ID == "sid" {
				fields[i].Required = true
			}
		}
	}
	fields = append(fields,
		tumblrBrowserUserAgentField(),
		bridgev2.LoginCookieField{
			ID:       "api_token",
			Required: false,
			Sources: []bridgev2.LoginCookieFieldSource{
				{Type: bridgev2.LoginCookieTypeRequestHeader, Name: "Authorization", RequestURLRegex: `^https://www\.tumblr\.com/api/.*`},
				{Type: bridgev2.LoginCookieTypeSpecial, Name: "com.ifixrobots.tumblr_dms.api_token"},
			},
		},
		bridgev2.LoginCookieField{
			ID:       "csrf_token",
			Required: false,
			Sources: []bridgev2.LoginCookieFieldSource{
				{Type: bridgev2.LoginCookieTypeRequestHeader, Name: "X-CSRF", RequestURLRegex: `^https://www\.tumblr\.com/api/.*`},
				{Type: bridgev2.LoginCookieTypeRequestHeader, Name: "X-CSRF-Token", RequestURLRegex: `^https://www\.tumblr\.com/api/.*`},
				{Type: bridgev2.LoginCookieTypeSpecial, Name: "com.ifixrobots.tumblr_dms.csrf_token"},
			},
		},
		bridgev2.LoginCookieField{
			ID:       "api_version",
			Required: false,
			Sources: []bridgev2.LoginCookieFieldSource{
				{Type: bridgev2.LoginCookieTypeRequestHeader, Name: "X-Version", RequestURLRegex: `^https://www\.tumblr\.com/api/.*`},
			},
		},
	)
	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeCookies,
		StepID:       loginStepIDCookies,
		Instructions: instructions,
		CookiesParams: &bridgev2.LoginCookiesParams{
			URL:               tl.cookieStepURL(),
			WaitForURLPattern: `^https://www\.tumblr\.com/(?:messages|messaging|dashboard|blog/[^/?#]+/messages)(?:[/?#].*)?$`,
			Fields:            fields,
			ExtractJS:         tumblrExtractJSSession,
		},
	}
}

// cookieStepURL is where the sign-in window opens. Tumblr's /auth/<provider> answers with a redirect
// to Google's or Apple's sign-in page, and after sign-in returns to redirectTo.
func (tl *TumblrLogin) cookieStepURL() string {
	if tl.ssoProvider != "" {
		return "https://www.tumblr.com/auth/" + tl.ssoProvider + "?redirectTo=%2Fmessages"
	}
	return "https://www.tumblr.com/messages"
}

func (tl *TumblrLogin) ssoInstructions() l10n.Message {
	if tl.ssoProvider == "apple" {
		return msgStepSignInAppleInstructions.Message()
	}
	return msgStepSignInGoogleInstructions.Message()
}

func (tl *TumblrLogin) webLoginStep(instructions l10n.Message) *bridgev2.LoginStep {
	tl.clearPendingAuthentication()
	tl.browser = true
	return tl.cookieStep(instructions)
}

func (tl *TumblrLogin) Cancel() {
	tl.reset()
}

func (tl *TumblrLogin) SubmitUserInput(ctx context.Context, input map[string]string) (*bridgev2.LoginStep, error) {
	if err := tl.validateConnector(); err != nil {
		return nil, err
	}
	switch tl.step {
	case loginStepIDCredentials:
		return tl.submitCredentials(ctx, input)
	case loginStepIDTwoFactor:
		return tl.submitTwoFactor(ctx, input)
	case loginStepIDBlog:
		return tl.submitBlog(ctx, input)
	default:
		return nil, tumblrLoginSessionExpiredError()
	}
}

func (tl *TumblrLogin) submitCredentials(_ context.Context, input map[string]string) (*bridgev2.LoginStep, error) {
	identifier := strings.TrimSpace(input[loginFieldIdentifier])
	password := input[loginFieldPassword]
	if identifier == "" || password == "" {
		return tl.credentialsStep(msgStepCredentialsMissingInstructions.Message()), nil
	}
	if !tumblrLoginEmailPattern.MatchString(identifier) {
		if tl.User != nil {
			tl.User.Log.Debug().Str("identifier_kind", "non_email").Msg("Rejected Tumblr native login identifier")
		}
		return tl.credentialsStep(msgStepEmailRequiredInstructions.Message()), nil
	}

	tl.identifier = identifier
	tl.password = password
	tl.twoFactor = ""
	return tl.browserVerificationStep(msgStepPreparingInstructions.Message()), nil
}

func (tl *TumblrLogin) submitTwoFactor(ctx context.Context, input map[string]string) (*bridgev2.LoginStep, error) {
	code := strings.TrimSpace(input[loginFieldTwoFactor])
	if code == "" {
		return tl.twoFactorStep(msgStepTwoFactorInstructions.Message()), nil
	}
	tl.twoFactor = code
	return tl.browserVerificationStep(msgStepPreparingInstructions.Message()), nil
}

func (tl *TumblrLogin) submitPassword(ctx context.Context, blackboxSessionID string) (*bridgev2.LoginStep, error) {
	if tl.client == nil || tl.identifier == "" || tl.password == "" {
		return nil, tumblrLoginSessionExpiredError()
	}
	err := tl.client.PasswordLogin(ctx, tumblr.PasswordLoginRequest{
		Identifier:        tl.identifier,
		Password:          tl.password,
		TwoFactor:         tl.twoFactor,
		BlackboxSessionID: blackboxSessionID,
	})
	if err != nil {
		if tumblrClientHTTPError(err) {
			return tl.clientHTTPRetryStep(), nil
		}
		tl.logPasswordLoginRejection(err, blackboxSessionID)
		needsTwoFactor := tumblr.LoginNeedsTwoFactor(err)
		needsCaptcha := tumblr.LoginNeedsCaptcha(err)
		switch {
		case tumblrLoginMustStopForStatus(err):
			tl.clearPendingAuthentication()
			return nil, tumblrLoginValidationError(err)
		case tumblr.LoginRequiresPasswordReset(err):
			tl.clearPendingAuthentication()
			return nil, tumblrPasswordResetRequiredError()
		case tumblr.LoginRequiresConsent(err):
			tl.clearPendingAuthentication()
			return nil, tumblrConsentRequiredError()
		case tumblr.LoginAccountPendingDeletion(err):
			tl.clearPendingAuthentication()
			return nil, tumblrAccountPendingDeletionError()
		case needsCaptcha:
			return tl.webLoginStep(msgStepSignInInstructions.Message()), nil
		case needsTwoFactor && tl.twoFactor == "":
			return tl.twoFactorStep(msgStepTwoFactorInstructions.Message()), nil
		case needsTwoFactor:
			tl.twoFactor = ""
			return tl.twoFactorStep(msgStepTwoFactorRejectedInstructions.Message()), nil
		case tumblr.IsLoginInputError(err) && tl.twoFactor != "":
			tl.twoFactor = ""
			return tl.twoFactorStep(msgStepTwoFactorRejectedInstructions.Message()), nil
		case tumblrHTTPStatus(err) == http.StatusUnauthorized:
			tl.passwordRejections++
			if tl.passwordRejections >= 2 {
				return tl.webLoginStep(msgStepPasswordRejectedBrowserInstructions.Message()), nil
			}
			tl.clearPendingAuthentication()
			return tl.credentialsStep(msgStepPasswordRejectedInstructions.Message()), nil
		case tumblr.IsLoginInputError(err):
			tl.clearPendingAuthentication()
			return tl.credentialsStep(msgStepSignInFailedInstructions.Message()), nil
		default:
			tl.clearPendingAuthentication()
			tl.logValidationError(err)
			return nil, tumblrLoginValidationError(err)
		}
	}
	tl.identifier = ""
	tl.password = ""
	tl.twoFactor = ""
	return tl.finishAuthentication(ctx, tl.client)
}

func (tl *TumblrLogin) submitBlog(ctx context.Context, input map[string]string) (*bridgev2.LoginStep, error) {
	selection := strings.TrimSpace(input[loginFieldBlog])
	blog, ok := tl.blogs[selection]
	if !ok {
		return tl.blogStep(msgStepBlogInstructions.Message()), nil
	}
	if tl.client == nil || tl.userInfo == nil {
		return nil, tumblrLoginSessionExpiredError()
	}
	return tl.completeLogin(ctx, tl.client, tl.userInfo, &blog)
}

func (tl *TumblrLogin) SubmitCookies(ctx context.Context, cookies map[string]string) (*bridgev2.LoginStep, error) {
	if tl.step == loginStepIDBrowserVerification {
		return tl.submitBrowserVerification(ctx, cookies)
	}
	return tl.submitCookieInput(ctx, cookies)
}

func (tl *TumblrLogin) submitBrowserVerification(ctx context.Context, input map[string]string) (*bridgev2.LoginStep, error) {
	blackboxSessionID := strings.TrimSpace(input[loginFieldBlackbox])
	browserUserAgent := normalizeOptionalHeaderCredential(input[loginFieldUserAgent])
	if blackboxSessionID == "" {
		if tl.User != nil {
			tl.User.Log.Debug().Msg("Tumblr browser verification returned no Blackbox session, switching to tumblr.com sign-in")
		}
		return tl.webLoginStep(msgStepVerificationFailedBrowserInstructions.Message()), nil
	}
	if browserUserAgent == "" {
		tl.clearPendingAuthentication()
		return tl.credentialsStep(msgStepVerificationFailedInstructions.Message()), nil
	}
	if tl.client != nil && tl.browserUserAgent != browserUserAgent {
		tl.clearPendingAuthentication()
		return tl.credentialsStep(msgStepVerificationBrowserChangedInstructions.Message()), nil
	}
	if tl.client == nil {
		client := tumblr.NewClient(tumblr.Options{
			UserAgent:  browserUserAgent,
			HTTPClient: tl.newLoginHTTPClient(),
		})
		if err := client.PrepareLogin(ctx); err != nil {
			if tumblrClientHTTPError(err) {
				return tl.clientHTTPRetryStep(), nil
			}
			tl.clearPendingAuthentication()
			tl.logValidationError(err)
			return nil, tumblrLoginValidationError(err)
		}
		tl.client = client
		tl.browserUserAgent = browserUserAgent
	}
	return tl.submitPassword(ctx, blackboxSessionID)
}

func (tl *TumblrLogin) submitCookieInput(ctx context.Context, cookies map[string]string) (*bridgev2.LoginStep, error) {
	if err := tl.validateConnector(); err != nil {
		return nil, err
	}
	tl.logSubmittedFields(cookies)
	sessionCookies := tumblr.SessionCookiesFromMap(cookies)
	apiToken, csrfToken, apiVersion := loginTokensFromInput(cookies)
	if !tumblr.HasSessionCookies(sessionCookies) {
		return nil, tumblrIncompleteLoginError()
	}
	browserUserAgent := normalizeOptionalHeaderCredential(cookies[loginFieldUserAgent])
	if browserUserAgent == "" {
		return tl.cookieStep(msgStepNoBrowserIdentityInstructions.Message()), nil
	}
	client := tumblr.NewClient(tumblr.Options{
		Cookies:    tumblr.NewCookieJar(sessionCookies),
		APIToken:   apiToken,
		CSRFToken:  csrfToken,
		APIVersion: apiVersion,
		UserAgent:  browserUserAgent,
		HTTPClient: tl.newLoginHTTPClient(),
	})
	tl.browserUserAgent = browserUserAgent
	return tl.finishAuthentication(ctx, client)
}

func (tl *TumblrLogin) finishAuthentication(ctx context.Context, client *tumblr.Client) (*bridgev2.LoginStep, error) {
	if client == nil {
		return nil, fmt.Errorf("tumblr login client is missing")
	}
	if tl.User == nil {
		return nil, fmt.Errorf("matrix user is required to complete tumblr login")
	}
	if tl.override != nil {
		unlock := lockTumblrReauthentication(tl.override.ID)
		defer unlock()
	}
	if err := client.Bootstrap(ctx); err != nil {
		if tumblrClientHTTPError(err) {
			return tl.clientHTTPRetryStep(), nil
		}
		tl.logValidationError(err)
		return nil, tumblrLoginValidationError(err)
	}
	if client.APIToken() == "" {
		return nil, tumblrIncompleteLoginError()
	}
	userInfo, err := client.CurrentUser(ctx)
	if err != nil {
		if tumblrClientHTTPError(err) {
			return tl.clientHTTPRetryStep(), nil
		}
		tl.logValidationError(err)
		return nil, tumblrLoginValidationError(err)
	}
	if userInfo != nil && len(userInfo.UnknownShape) > 0 {
		tl.User.Log.Warn().Strs("response_shape", userInfo.UnknownShape).Msg("Tumblr user info response had an unrecognized shape")
	}
	if tl.override != nil {
		var overrideMeta *UserLoginMetadata
		if oldClient, ok := tl.override.Client.(*TumblrClient); ok {
			overrideMeta, err = oldClient.loginMetadataSnapshot()
			if err != nil {
				return nil, fmt.Errorf("read saved tumblr login: %w", err)
			}
		} else if rawMeta, ok := tl.override.Metadata.(*UserLoginMetadata); ok && rawMeta != nil {
			overrideMeta = rawMeta.clone()
		}
		if overrideMeta == nil || !validRemoteID(strings.TrimSpace(overrideMeta.SelectedBlogUUID)) {
			return nil, tumblrReauthMismatchError("The saved Tumblr blog is missing its exact account ID. Remove it and connect it again.", mautrix.LoginErrorKindInternal)
		}
		blog, err := selectedBlogFromCurrentUser(userInfo, overrideMeta)
		if errors.Is(err, errSelectedBlogCannotMessage) {
			tl.logValidationError(err)
			return nil, tumblrNoMessagingBlogError()
		} else if err != nil {
			tl.logValidationError(err)
			var kind mautrix.LoginErrorKind
			if errors.Is(err, errSelectedBlogUnavailable) {
				kind = mautrix.LoginErrorKindUserInput
			}
			return nil, tumblrReauthMismatchError("This sign-in does not include the same Tumblr blog. Sign in to the account that owns the saved blog.", kind)
		}
		return tl.completeLogin(ctx, client, userInfo, blog)
	}

	blogs := messagingBlogs(userInfo)
	if len(blogs) == 0 {
		err = fmt.Errorf("tumblr account has no valid blogs that can use private messages")
		tl.logValidationError(err)
		return nil, tumblrNoMessagingBlogError()
	}
	if len(blogs) == 1 {
		return tl.completeLogin(ctx, client, userInfo, &blogs[0])
	}

	tl.client = client
	tl.userInfo = userInfo
	tl.blogs = make(map[string]tumblr.Blog, len(blogs))
	tl.blogOptions = make([]string, 0, len(blogs))
	for _, blog := range blogs {
		label := "@" + blog.Name
		tl.blogs[label] = blog
		tl.blogOptions = append(tl.blogOptions, label)
	}
	return tl.blogStep(msgStepBlogInstructions.Message()), nil
}

func (tl *TumblrLogin) completeLogin(ctx context.Context, client *tumblr.Client, userInfo *tumblr.UserInfoResponse, blog *tumblr.Blog) (*bridgev2.LoginStep, error) {
	if blog == nil {
		return nil, fmt.Errorf("tumblr blog selection is missing")
	}
	replacementLogin := tl.override
	cookies := client.Cookies()
	if !tumblr.HasSessionCookies(cookies.Values()) {
		return nil, tumblrIncompleteLoginError()
	}
	meta := &UserLoginMetadata{
		SessionCookies:   cookies,
		APIToken:         client.APIToken(),
		CSRFToken:        client.CSRFToken(),
		APIVersion:       client.APIVersion(),
		UserAgent:        tl.browserUserAgent,
		UserName:         userName(userInfo, blog),
		SelectedBlogName: blog.Name,
		SelectedBlogUUID: blog.UUID,
	}
	remoteName := blog.Name
	remoteProfile := &status.RemoteProfile{
		Username: remoteName,
		Name:     displayName(tl.tc, blog),
	}
	loginID := tumblrid.MakeUserLoginID(blog.UUID)
	if loginID == "" {
		loginID = tumblrid.MakeUserLoginID(blog.Name)
	}
	if tl.override != nil && loginID != tl.override.ID {
		return nil, tumblrReauthMismatchError("This sign-in returned a different Tumblr blog. Sign in to the account that owns the saved blog.", mautrix.LoginErrorKindUserInput)
	}
	var conflictingLogin *bridgev2.UserLogin
	if replacementLogin == nil {
		unlock := lockTumblrReauthentication(loginID)
		defer unlock()
		existing, lookupErr := tl.User.Bridge.GetExistingUserLoginByID(ctx, loginID)
		if lookupErr != nil {
			return nil, fmt.Errorf("check for existing tumblr login: %w", lookupErr)
		}
		if existing != nil && existing.UserMXID == tl.User.MXID {
			replacementLogin = existing
		} else if existing != nil {
			conflictingLogin = existing
		}
	}

	var previousClient bridgev2.NetworkAPI
	var previousMetadata any
	var previousRemoteName string
	var previousRemoteProfile status.RemoteProfile
	if replacementLogin != nil {
		previousClient = replacementLogin.Client
		if oldClient, ok := previousClient.(*TumblrClient); ok {
			oldClient.retireForReplacement()
		}
		if previousClient != nil {
			previousClient.Disconnect()
		}
		// Disconnect waits for the old generation's session and push workers, so
		// all reusable metadata is stable before NewLogin updates the shared login.
		previousMetadata = replacementLogin.Metadata
		if replacementMeta, ok := replacementLogin.Metadata.(*UserLoginMetadata); ok && replacementMeta != nil {
			previousMetadata = replacementMeta.clone()
			meta.PushKeys = replacementMeta.PushKeys.clone()
		}
		previousRemoteName = replacementLogin.RemoteName
		previousRemoteProfile = replacementLogin.RemoteProfile
	} else if conflictingLogin != nil {
		if oldClient, ok := conflictingLogin.Client.(*TumblrClient); ok {
			oldClient.retireForReplacement()
		}
	}
	userLogin, err := tl.User.NewLogin(
		ctx,
		&database.UserLogin{
			ID:            loginID,
			Metadata:      meta,
			RemoteName:    remoteName,
			RemoteProfile: *remoteProfile,
		},
		&bridgev2.NewLoginParams{
			DeleteOnConflict: true,
			LoadUserLogin: func(ctx context.Context, login *bridgev2.UserLogin) error {
				return tl.tc.LoadUserLogin(ctx, login)
			},
		},
	)
	if err != nil {
		if replacementLogin != nil {
			replacementClient := replacementLogin.Client
			if replacementClient != nil && replacementClient != previousClient {
				if newClient, ok := replacementClient.(*TumblrClient); ok {
					newClient.retireForReplacement()
				}
				replacementClient.Disconnect()
			}
			replacementLogin.Metadata = previousMetadata
			replacementLogin.RemoteName = previousRemoteName
			replacementLogin.RemoteProfile = previousRemoteProfile
			replacementLogin.Client = previousClient
			if previousClient != nil {
				if oldClient, ok := previousClient.(*TumblrClient); ok {
					oldClient.reactivateAfterReplacementFailure()
				}
				go previousClient.Connect(tl.backgroundContext())
			}
		}
		return nil, err
	}
	go userLogin.Client.Connect(tl.backgroundContext())
	tl.reset()

	return &bridgev2.LoginStep{
		Type:         bridgev2.LoginStepTypeComplete,
		StepID:       loginStepIDComplete,
		Instructions: msgStepCompleteInstructions.Render(l10n.Params{"blog": strings.TrimPrefix(remoteName, "@")}),
		CompleteParams: &bridgev2.LoginCompleteParams{
			UserLoginID: userLogin.ID,
			UserLogin:   userLogin,
		},
	}, nil
}

func (tl *TumblrLogin) backgroundContext() context.Context {
	if tl != nil && tl.tc != nil && tl.tc.Bridge != nil && tl.tc.Bridge.BackgroundCtx != nil {
		return tl.tc.Bridge.BackgroundCtx
	}
	return context.Background()
}

func (tl *TumblrLogin) logSubmittedFields(input map[string]string) {
	if tl == nil || tl.User == nil {
		return
	}
	fields := make([]string, 0, len(input))
	for key, value := range input {
		fields = append(fields, fmt.Sprintf("%s:%d", key, len(value)))
	}
	sort.Strings(fields)
	tl.User.Log.Debug().Strs("fields", fields).Msg("Received Tumblr login credential fields")
}

func (tl *TumblrLogin) logValidationError(err error) {
	if tl == nil || tl.User == nil || err == nil {
		return
	}
	withTumblrErrorBody(tl.User.Log.Debug().Err(err), err).Msg("Tumblr login validation failed")
}

func (tl *TumblrLogin) logPasswordLoginRejection(err error, blackboxSessionID string) {
	if tl == nil || tl.User == nil || err == nil {
		return
	}
	event := tl.User.Log.Debug()
	if !event.Enabled() {
		return
	}
	event.Str("identifier_kind", "email").
		Bool("blackbox_present", strings.TrimSpace(blackboxSessionID) != "")
	var apiErr *tumblr.Error
	if errors.As(err, &apiErr) {
		event.Int("status_code", apiErr.StatusCode).
			Bool("captcha_required", apiErr.CaptchaRequired)
		codes := make([]int, 0, len(apiErr.Errors))
		for _, item := range apiErr.Errors {
			codes = append(codes, item.Code)
		}
		if len(codes) > 0 {
			event.Ints("api_error_codes", codes)
		}
		recognizedCode := apiErr.ErrorCode == ""
		switch apiErr.ErrorCode {
		case "captcha_invalid", "tfa_invalid", "password_reset":
			event.Str("error_code", apiErr.ErrorCode)
			recognizedCode = true
		}
		if len(apiErr.Errors) == 0 || !recognizedCode {
			withTumblrErrorShape(event, err)
		}
	} else {
		withTumblrErrorShape(event, err)
	}
	event.Msg("Tumblr native password login rejected")
}

func tumblrLoginMustStopForStatus(err error) bool {
	statusCode := tumblrHTTPStatus(err)
	return statusCode == http.StatusTooManyRequests || statusCode >= http.StatusInternalServerError
}

func (tl *TumblrLogin) validateConnector() error {
	if tl == nil || tl.tc == nil {
		return fmt.Errorf("tumblr connector is missing")
	}
	return nil
}

func tumblrLoginValidationError(err error) error {
	var mapped error
	statusCode := tumblrHTTPStatus(err)
	switch {
	case statusCode == http.StatusTooManyRequests:
		mapped = tumblrRateLimitedError()
	case statusCode >= http.StatusInternalServerError:
		mapped = tumblrLoginUnavailableError()
	case tumblr.IsAuthError(err):
		mapped = bridgev2.RespError{
			ErrCode:        "FI.MAU.TUMBLRDMS.BAD_CREDENTIALS",
			Err:            "Tumblr couldn't verify this sign-in. Check your credentials and try again.",
			StatusCode:     http.StatusUnauthorized,
			LoginErrorKind: mautrix.LoginErrorKindUserInput,
		}
	case tumblr.IsIncompleteSession(err):
		mapped = tumblrIncompleteLoginError()
	case tumblr.IsForbidden(err):
		mapped = bridgev2.RespError{
			ErrCode:    "FI.MAU.TUMBLRDMS.LOGIN_FORBIDDEN",
			Err:        "Tumblr did not allow Beeper to finish signing in. Please try again later.",
			StatusCode: http.StatusForbidden,
		}
	default:
		mapped = tumblrLoginUnavailableError()
	}
	return fmt.Errorf("%w: %w", mapped, err)
}

func tumblrLoginUnavailableError() error {
	return bridgev2.RespError(mautrix.MUnknown.WithMessage("Tumblr couldn't be reached to finish signing in. Please try again."))
}

func tumblrRateLimitedError() error {
	return bridgev2.RespError(mautrix.MLimitExceeded.WithMessage("Tumblr temporarily limited sign-in attempts. Wait a few minutes and try again.").WithStatus(http.StatusBadRequest)).WithLoginErrorKind(mautrix.LoginErrorKindRemoteLimit)
}

func tumblrPasswordResetRequiredError() error {
	return bridgev2.RespError{
		ErrCode:        "FI.MAU.TUMBLRDMS.PASSWORD_RESET_REQUIRED",
		Err:            "Tumblr requires this account's password to be reset before it can sign in.",
		StatusCode:     http.StatusForbidden,
		LoginErrorKind: mautrix.LoginErrorKindUserAccount,
	}
}

func tumblrConsentRequiredError() error {
	return bridgev2.RespError{
		ErrCode:        "FI.MAU.TUMBLRDMS.CONSENT_REQUIRED",
		Err:            "Tumblr needs you to accept its privacy and advertising consent first. Open tumblr.com in a web browser, sign in, accept the consent prompt, then try again.",
		StatusCode:     http.StatusForbidden,
		LoginErrorKind: mautrix.LoginErrorKindUserAccount,
	}
}

func tumblrAccountPendingDeletionError() error {
	return bridgev2.RespError{
		ErrCode:        "FI.MAU.TUMBLRDMS.ACCOUNT_PENDING_DELETION",
		Err:            "This Tumblr account is pending deletion and can't be connected.",
		StatusCode:     http.StatusForbidden,
		LoginErrorKind: mautrix.LoginErrorKindUserAccount,
	}
}

func tumblrIncompleteLoginError() error {
	return bridgev2.RespError{
		ErrCode:    "FI.MAU.TUMBLRDMS.INCOMPLETE_LOGIN",
		Err:        "Tumblr sign-in did not return a usable session. Try again.",
		StatusCode: http.StatusBadRequest,
	}
}

func tumblrNoMessagingBlogError() error {
	return bridgev2.RespError{
		ErrCode:        "FI.MAU.TUMBLRDMS.NO_MESSAGING_BLOG",
		Err:            "This Tumblr account didn't return a blog that can use private messages.",
		StatusCode:     http.StatusForbidden,
		LoginErrorKind: mautrix.LoginErrorKindUserAccount,
	}
}

func tumblrReauthMismatchError(message string, kind mautrix.LoginErrorKind) error {
	return bridgev2.RespError{
		ErrCode:        "FI.MAU.TUMBLRDMS.REAUTH_ACCOUNT_MISMATCH",
		Err:            message,
		StatusCode:     http.StatusConflict,
		LoginErrorKind: kind,
	}
}

func loginTokensFromInput(input map[string]string) (apiToken, csrfToken, apiVersion string) {
	curlText := input["cookie_header"]
	apiToken = normalizeBearerToken(input["api_token"])
	if apiToken == "" {
		apiToken = normalizeBearerToken(tumblr.HeaderValueFromText(curlText, "Authorization"))
	}
	csrfToken = normalizeOptionalHeaderCredential(input["csrf_token"])
	if csrfToken == "" {
		csrfToken = normalizeOptionalHeaderCredential(tumblr.HeaderValueFromText(curlText, "X-CSRF"))
	}
	if csrfToken == "" {
		csrfToken = normalizeOptionalHeaderCredential(tumblr.HeaderValueFromText(curlText, "X-CSRF-Token"))
	}
	apiVersion = normalizeOptionalHeaderCredential(input["api_version"])
	if apiVersion == "" {
		apiVersion = normalizeOptionalHeaderCredential(tumblr.HeaderValueFromText(curlText, "X-Version"))
	}
	return apiToken, csrfToken, apiVersion
}

func messagingBlogs(info *tumblr.UserInfoResponse) []tumblr.Blog {
	if info == nil {
		return nil
	}
	blogs := make([]tumblr.Blog, 0, len(info.Blogs))
	seen := make(map[string]struct{}, len(info.Blogs))
	for _, candidate := range info.Blogs {
		if !candidate.CanMessage || candidate.IsGroupChannel {
			continue
		}
		blog, ok := normalizedMessagingBlog(candidate)
		if !ok {
			continue
		}
		if _, duplicate := seen[blog.UUID]; duplicate {
			continue
		}
		seen[blog.UUID] = struct{}{}
		blogs = append(blogs, blog)
	}
	sort.Slice(blogs, func(i, j int) bool {
		if blogs[i].Primary != blogs[j].Primary {
			return blogs[i].Primary
		}
		return blogs[i].Name < blogs[j].Name
	})
	return blogs
}

func selectedBlogFromCurrentUser(info *tumblr.UserInfoResponse, meta *UserLoginMetadata) (*tumblr.Blog, error) {
	if info == nil {
		return nil, fmt.Errorf("tumblr account response was empty")
	}
	if meta == nil {
		return nil, fmt.Errorf("tumblr login metadata is missing")
	}
	for i := range info.Blogs {
		if info.Blogs[i].UUID != meta.SelectedBlogUUID {
			continue
		}
		if !info.Blogs[i].CanMessage || info.Blogs[i].IsGroupChannel {
			return nil, errSelectedBlogCannotMessage
		}
		blog, ok := normalizedMessagingBlog(info.Blogs[i])
		if !ok {
			return nil, fmt.Errorf("selected tumblr blog is missing name or uuid or has invalid identifiers")
		}
		return &blog, nil
	}
	return nil, errSelectedBlogUnavailable
}

func normalizedMessagingBlog(blog tumblr.Blog) (tumblr.Blog, bool) {
	blog.Name = tumblr.NormalizeBlogName(blog.Name)
	if blog.Name == "" || !validRemoteID(blog.UUID) {
		return tumblr.Blog{}, false
	}
	return blog, true
}

func userName(info *tumblr.UserInfoResponse, blog *tumblr.Blog) string {
	if info != nil && info.User != nil && info.User.Name != "" {
		if normalized := tumblr.NormalizeBlogName(info.User.Name); normalized != "" {
			return normalized
		}
	}
	if blog != nil {
		return blog.Name
	}
	return ""
}

func displayName(tc *TumblrConnector, blog *tumblr.Blog) string {
	if blog == nil {
		return ""
	}
	if tc == nil {
		return fallbackDisplayname(blog.Name, blog.Title)
	}
	return tc.Config.FormatDisplayname(blog.Name, blog.Title)
}

func normalizeBearerToken(input string) string {
	input = strings.TrimSpace(input)
	if input == "" {
		return ""
	}
	if strings.ContainsAny(input, "\r\n") {
		return ""
	}
	if len(input) < len("bearer") || !strings.EqualFold(input[:len("bearer")], "bearer") {
		return normalizeOptionalHeaderCredential(input)
	}
	remainder := strings.TrimSpace(input[len("bearer"):])
	if remainder == "" || remainder == input[len("bearer"):] {
		return normalizeOptionalHeaderCredential(input)
	}
	return normalizeOptionalHeaderCredential(remainder)
}
