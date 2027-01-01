package connector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"github.com/beeper/tumblr-dms/pkg/tumblr"
	"github.com/beeper/tumblr-dms/pkg/tumblrid"
)

var _ bridgev2.IdentifierResolvingNetworkAPI = (*TumblrClient)(nil)
var _ bridgev2.UserSearchingNetworkAPI = (*TumblrClient)(nil)

func (tc *TumblrClient) ResolveIdentifier(ctx context.Context, identifier string, createChat bool) (*bridgev2.ResolveIdentifierResponse, error) {
	if !tc.beginOwnedOperation() {
		return nil, bridgev2.ErrNotLoggedIn
	}
	defer tc.endOwnedOperation()
	normalized := tumblr.NormalizeBlogName(identifier)
	if normalized == "" {
		return nil, bridgev2.RespError(mautrix.MInvalidParam.WithMessage("Enter a Tumblr blog name"))
	}
	if createChat {
		return nil, bridgev2.RespError(mautrix.MUnrecognized.WithMessage(
			"Starting new Tumblr chats from Beeper is not available yet",
		))
	}
	if !tc.IsLoggedIn() {
		return nil, bridgev2.ErrNotLoggedIn
	}
	if _, err := tc.validatedLoginMetadata(); err != nil {
		return nil, err
	}
	client, err := tc.tumblrClient()
	if err != nil {
		return nil, err
	}
	resp, err := client.GetBlogInfo(ctx, normalized)
	if err != nil {
		if tumblr.IsNotFound(err) {
			return nil, nil
		}
		err = tc.handleRemoteError(err)
		logTumblrDriftError(tc.log(), err, "Failed to resolve Tumblr blog")
		return nil, wrapTumblrRespError(err)
	}
	if resp == nil || resp.Blog == nil || tumblrBlogUserID(*resp.Blog) == "" {
		if resp != nil && len(resp.RawShape) > 0 {
			if log := tc.log(); log != nil {
				log.Warn().Strs("response_shape", resp.RawShape).Msg("Tumblr blog info response had an unrecognized shape")
			}
		}
		return nil, nil
	}
	return tc.resolveResponseForBlog(ctx, *resp.Blog)
}

func (tc *TumblrClient) SearchUsers(ctx context.Context, query string) ([]*bridgev2.ResolveIdentifierResponse, error) {
	if !tc.beginOwnedOperation() {
		return nil, bridgev2.ErrNotLoggedIn
	}
	defer tc.endOwnedOperation()
	query = strings.TrimSpace(query)
	if query == "" {
		return nil, nil
	}
	if !tc.IsLoggedIn() {
		return nil, bridgev2.ErrNotLoggedIn
	}
	meta, err := tc.validatedLoginMetadata()
	if err != nil {
		return nil, err
	}
	client, err := tc.tumblrClient()
	if err != nil {
		return nil, err
	}
	resp, err := client.SearchParticipantSuggestions(ctx, meta.SelectedBlogName, query, 10)
	if err != nil {
		err = tc.handleRemoteError(err)
		logTumblrDriftError(tc.log(), err, "Failed to search Tumblr participant suggestions")
		return nil, wrapTumblrRespError(err)
	}
	if resp != nil && len(resp.UnknownShape) > 0 {
		if log := tc.log(); log != nil {
			log.Warn().Strs("response_shape", resp.UnknownShape).Msg("Tumblr participant suggestions response had an unrecognized shape")
		}
	}
	results := make([]*bridgev2.ResolveIdentifierResponse, 0, len(resp.Blogs))
	for _, blog := range resp.Blogs {
		blog, err = tc.hydrateSuggestionBlog(ctx, client, blog)
		if err != nil {
			return nil, wrapTumblrRespError(err)
		}
		resolveResp, err := tc.resolveResponseForBlog(ctx, blog)
		if err != nil {
			return nil, err
		}
		if resolveResp != nil {
			results = append(results, resolveResp)
		}
	}
	return results, nil
}

func (tc *TumblrClient) hydrateSuggestionBlog(ctx context.Context, client *tumblr.Client, blog tumblr.Blog) (tumblr.Blog, error) {
	if validRemoteID(blog.UUID) || tumblrBlogNameID(blog.Name) == "" || client == nil {
		return blog, nil
	}
	resp, err := client.GetBlogInfo(ctx, blog.Name)
	if err != nil {
		if tumblr.IsNotFound(err) {
			return tumblr.Blog{}, nil
		}
		err = tc.handleRemoteError(err)
		logTumblrDriftError(tc.log(), err, "Failed to hydrate Tumblr participant suggestion")
		return tumblr.Blog{}, err
	}
	if resp == nil || resp.Blog == nil || !validRemoteID(resp.Blog.UUID) {
		if resp != nil && len(resp.RawShape) > 0 {
			if log := tc.log(); log != nil {
				log.Warn().Strs("response_shape", resp.RawShape).Msg("Tumblr blog info response had an unrecognized shape")
			}
		}
		return tumblr.Blog{}, nil
	}
	if resp.Blog.Name == "" {
		resp.Blog.Name = blog.Name
	}
	if resp.Blog.Title == "" {
		resp.Blog.Title = blog.Title
	}
	if len(resp.Blog.Avatar) == 0 {
		resp.Blog.Avatar = blog.Avatar
	}
	return *resp.Blog, nil
}

func (tc *TumblrClient) resolveResponseForBlog(ctx context.Context, blog tumblr.Blog) (*bridgev2.ResolveIdentifierResponse, error) {
	userID := tumblrBlogUserID(blog)
	if userID == "" {
		return nil, nil
	}
	var ghost *bridgev2.Ghost
	if tc.connector != nil && tc.connector.Bridge != nil {
		var err error
		ghost, err = tc.connector.Bridge.GetGhostByID(ctx, userID)
		if err != nil {
			return nil, err
		}
	}
	return &bridgev2.ResolveIdentifierResponse{
		Ghost:    ghost,
		UserID:   userID,
		UserInfo: tc.blogUserInfo(blog),
	}, nil
}

func (tc *TumblrClient) pendingDMPortalKey(participantIDs []string) networkid.PortalKey {
	joined := strings.Join(participantIDs, "\x00")
	sum := sha256.Sum256([]byte(joined))
	return tc.portalKey(pendingDMPortalPrefix + hex.EncodeToString(sum[:16]))
}

const pendingDMPortalPrefix = "pending-dm:"

func isPendingDMPortalID(portalID string) bool {
	return strings.HasPrefix(portalID, pendingDMPortalPrefix)
}

func tumblrBlogUserID(blog tumblr.Blog) networkid.UserID {
	if validRemoteID(blog.UUID) {
		return tumblrid.MakeUserID(blog.UUID)
	}
	if name := tumblrBlogNameID(blog.Name); name != "" {
		return tumblrid.MakeUserID(name)
	}
	return ""
}

func tumblrBlogNameID(name string) string {
	raw := strings.TrimSpace(name)
	if raw == "" {
		return ""
	}
	normalized := tumblr.NormalizeBlogName(raw)
	if normalized == "" || !validRemoteID(normalized) {
		return ""
	}
	canonicalRaw := strings.TrimPrefix(strings.ToLower(raw), "@")
	if canonicalRaw != normalized {
		return ""
	}
	return normalized
}

func (tc *TumblrClient) blogUserInfo(blog tumblr.Blog) *bridgev2.UserInfo {
	displayName := tc.blogDisplayName(blog)
	info := &bridgev2.UserInfo{}
	if displayName != "" {
		info.Name = &displayName
	}
	if name := tumblrBlogNameID(blog.Name); name != "" {
		info.Identifiers = []string{"tumblr:" + name}
	}
	info.Avatar = tc.blogAvatar(blog)
	return info
}
