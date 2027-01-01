package tumblr

import (
	"context"
	"encoding/json"
	"net/http"

	"go.mau.fi/util/shape"
)

type StickerPack struct {
	ID          string       `json:"id"`
	Title       string       `json:"title"`
	Description string       `json:"description"`
	Image       MessageImage `json:"image"`
	Stickers    []Sticker    `json:"stickers"`
}

type Sticker struct {
	ID          string       `json:"id"`
	Description string       `json:"description"`
	Image       MessageImage `json:"image"`
}

func (c *Client) GetStickerPacks(ctx context.Context) ([]StickerPack, error) {
	var raw json.RawMessage
	if err := c.do(ctx, http.MethodGet, "/v2/stickerpacks", nil, nil, &raw); err != nil {
		return nil, err
	}
	var resp struct {
		StickerPacks *[]StickerPack `json:"stickerPacks"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return nil, &ResponseShapeError{
			Message:       "failed to parse Tumblr sticker pack list",
			Cause:         err,
			ResponseShape: shape.JSON(raw, 4),
		}
	}
	if resp.StickerPacks == nil {
		return nil, &ResponseShapeError{
			Message:       "invalid Tumblr sticker pack list",
			ResponseShape: shape.JSON(raw, 3),
		}
	}
	return *resp.StickerPacks, nil
}
