package tumblr

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"time"

	"go.mau.fi/util/shape"
)

const maxBlockListEmptyPages = 5

var blogUUIDPattern = regexp.MustCompile(`^t:[A-Za-z0-9_-]+$`)

func IsBlogUUID(value string) bool {
	return blogUUIDPattern.MatchString(value)
}

func (c *Client) SetBlogBlocked(ctx context.Context, owner, peer string, blocked bool) error {
	if !IsBlogUUID(owner) || !IsBlogUUID(peer) || owner == peer {
		return fmt.Errorf("invalid Tumblr block owner or target")
	}
	method := http.MethodDelete
	if blocked {
		method = http.MethodPost
	}
	return c.do(ctx, method, "/v2/blog/"+url.PathEscape(owner)+"/blocks", nil, map[string]string{"blocked_tumblelog": peer}, nil)
}

func (c *Client) ListBlockedBlogs(ctx context.Context, owner string) ([]Blog, error) {
	if !IsBlogUUID(owner) {
		return nil, fmt.Errorf("invalid Tumblr block list owner UUID")
	}
	var blogs []Blog
	seenIDs := make(map[string]bool)
	emptyPages := 0
	for offset := 0; ; {
		var raw json.RawMessage
		err := c.do(ctx, http.MethodGet, "/v2/blog/"+url.PathEscape(owner)+"/blocks", url.Values{
			"limit": {"20"}, "offset": {strconv.Itoa(offset)},
		}, nil, &raw)
		if err != nil {
			return nil, err
		}
		var page struct {
			Blogs *[]Blog        `json:"blockedTumblelogs"`
			Links *ResponseLinks `json:"links"`
			Other *ResponseLinks `json:"_links"`
		}
		if err = json.Unmarshal(raw, &page); err != nil {
			return nil, &ResponseShapeError{
				Message:       "failed to parse Tumblr block list",
				Cause:         err,
				ResponseShape: shape.JSON(raw, 4),
			}
		}
		if page.Blogs == nil {
			return nil, &ResponseShapeError{
				Message:       "invalid Tumblr block list",
				ResponseShape: shape.JSON(raw, 3),
			}
		}
		previousCount := len(blogs)
		for _, blog := range *page.Blogs {
			if !IsBlogUUID(blog.UUID) || blog.UUID == owner || seenIDs[blog.UUID] {
				continue
			}
			seenIDs[blog.UUID] = true
			blogs = append(blogs, blog)
		}
		if len(*page.Blogs) >= 20 && len(blogs) == previousCount {
			return nil, fmt.Errorf("tumblr block list pagination made no progress")
		}
		links := page.Links
		if links == nil {
			links = page.Other
		}
		if len(*page.Blogs) == 0 {
			emptyPages++
			if emptyPages > maxBlockListEmptyPages {
				return nil, fmt.Errorf("tumblr block list returned too many empty pages")
			}
		} else {
			emptyPages = 0
		}
		next := offset + len(*page.Blogs)
		if links != nil && links.Next != nil {
			if links.Next.Method != "" && links.Next.Method != http.MethodGet {
				return nil, &ResponseShapeError{
					Message:  "invalid Tumblr block list continuation method",
					KeyNames: shape.Keys(links.Next.QueryParams),
				}
			}
			value := links.Next.QueryParam("offset")
			var hrefQuery url.Values
			if value == "" {
				parsed, parseErr := url.Parse(links.Next.Href)
				if parseErr != nil {
					return nil, &ResponseShapeError{
						Message:  "invalid Tumblr block list continuation",
						Cause:    parseErr,
						URLShape: shape.URL(links.Next.Href),
						KeyNames: shape.Keys(links.Next.QueryParams),
					}
				}
				hrefQuery = parsed.Query()
				value = hrefQuery.Get("offset")
			}
			parsed, parseErr := strconv.Atoi(value)
			if parseErr != nil || parsed <= offset {
				keys := shape.Keys(links.Next.QueryParams)
				if len(keys) == 0 && len(hrefQuery) > 0 {
					keys = shape.Keys(hrefQuery)
				}
				return nil, &ResponseShapeError{
					Message:  "tumblr block list continuation did not advance",
					KeyNames: keys,
				}
			}
			next = parsed
		} else if len(*page.Blogs) < 20 {
			return blogs, nil
		}
		if next <= offset {
			return nil, fmt.Errorf("tumblr block list continuation did not advance")
		}
		offset = next
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}
