package connector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"time"

	"go.mau.fi/util/shape"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/beeper/tumblr-dms/pkg/msgconv"
	"github.com/beeper/tumblr-dms/pkg/tumblr"
)

var (
	errMatrixImageTooLarge = errors.New("matrix image is too large")
	errRequiredImageFormat = errors.New("image did not contain the required format")
)

const backfillMediaServerErrorAttempts = 3

const backfillMediaServerErrorDelay = 2 * time.Second

type matrixMediaUploadError struct {
	err error
}

func (e *matrixMediaUploadError) Error() string {
	return "matrix media upload failed"
}

func (e *matrixMediaUploadError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

func messageCanUseImageMedia(message tumblr.Message) bool {
	return msgconv.CanUseImageMedia(message)
}

func (tc *TumblrClient) maxDownloadBytes() int64 {
	if tc.connector != nil {
		if size := tc.connector.maxFileSize.Load(); size > 0 {
			return size
		}
	}
	return tumblr.DefaultMaxDownloadBytes
}

func (tc *TumblrClient) convertTumblrMessageWithMedia(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, message tumblr.Message, retryTransientDownloads bool) (*bridgev2.ConvertedMessage, error) {
	postRefGIFMode := message.PostRefGIFMode()
	if !messageCanUseImageMedia(message) {
		if message.Type == tumblr.MessageTypePostRef {
			if log := tc.log(); log != nil {
				log.Debug().
					Str("message_id_hash", logIdentifierHash(message.ID)).
					Msg("Keeping Tumblr post without GIF media inspection")
			}
		}
		return tc.convertTumblrMessage(message), nil
	}
	postRefGIFCandidates := message.Post.GIFPreviewCandidates()

	client, clientErr := tc.tumblrClient()
	if clientErr != nil {
		if postRefGIFMode == tumblr.PostRefGIFKnown {
			return tc.fallbackTumblrPostRefGIF(message, clientErr), nil
		}
		if postRefGIFMode == tumblr.PostRefGIFProbe {
			return tc.fallbackTumblrPostRefMedia(message, clientErr), nil
		}
		return nil, clientErr
	}
	if intent == nil {
		err := fmt.Errorf("matrix media uploader is not available")
		if postRefGIFMode == tumblr.PostRefGIFKnown {
			return tc.fallbackTumblrPostRefGIF(message, err), nil
		}
		if postRefGIFMode == tumblr.PostRefGIFProbe {
			return tc.fallbackTumblrPostRefMedia(message, err), nil
		}
		return nil, err
	}
	if postRefGIFMode != tumblr.PostRefGIFOrdinary {
		part, permanentlyUnavailable, err := tc.convertTumblrImage(
			ctx,
			portal,
			intent,
			client,
			message,
			postRefGIFCandidates,
			"image/gif",
			0,
			retryTransientDownloads,
		)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if !permanentlyUnavailable {
				return nil, err
			}
			if postRefGIFMode == tumblr.PostRefGIFProbe {
				if errors.Is(err, errRequiredImageFormat) {
					if log := tc.log(); log != nil {
						log.Debug().
							Str("message_id_hash", logIdentifierHash(message.ID)).
							Int("candidate_count", len(postRefGIFCandidates)).
							Msg("Keeping Tumblr post because all media candidates were non-GIF")
					}
					return tc.convertTumblrMessage(message), nil
				}
				return tc.fallbackTumblrPostRefMedia(message, err), nil
			}
			return tc.fallbackTumblrPostRefGIF(message, err), nil
		}
		if part == nil {
			if postRefGIFMode == tumblr.PostRefGIFProbe {
				return tc.fallbackTumblrPostRefMedia(message, fmt.Errorf("tumblr media probe returned no message part")), nil
			}
			return tc.fallbackTumblrPostRefGIF(message, fmt.Errorf("tumblr GIF conversion returned no message part")), nil
		}
		part.Content.Body = tc.convertTumblrMessage(message).Parts[0].Content.Body
		return &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{part}}, nil
	}
	parts := make([]*bridgev2.ConvertedMessagePart, 0, len(message.Images))
	for index, image := range message.Images {
		partID := tumblrImagePartID(index)
		part, permanentlyUnavailable, err := tc.convertTumblrImage(ctx, portal, intent, client, message, image.Candidates(), "", index, retryTransientDownloads)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if !permanentlyUnavailable {
				return nil, err
			}
			if log := tc.log(); log != nil {
				if evt := log.Warn(); evt.Enabled() {
					evt = withTumblrErrorBody(evt.Err(err), err).
						Str("message_id_hash", logIdentifierHash(message.ID)).
						Str("message_type", logMessageType(message.Type)).
						Int("logical_image_index", index)
					if !isDeletedMediaError(err) {
						if payloadShape := shape.JSON(message.Raw, 4); len(payloadShape) > 0 {
							evt = evt.Strs("payload_shape", payloadShape)
						}
					}
					evt.Msg("Using a Tumblr media notice after all image candidates failed")
				}
			}
			part = tumblrImageFailureNotice(message, index, len(message.Images))
		}
		part.ID = partID
		parts = append(parts, part)
	}
	if len(parts) == 0 {
		return tc.convertTumblrMessage(message), nil
	}
	return &bridgev2.ConvertedMessage{Parts: parts}, nil
}

func (tc *TumblrClient) fallbackTumblrPostRefGIF(message tumblr.Message, err error) *bridgev2.ConvertedMessage {
	if log := tc.log(); log != nil {
		if evt := log.Warn(); evt.Enabled() {
			evt = withTumblrErrorBody(evt.Err(err), err).
				Str("message_id_hash", logIdentifierHash(message.ID)).
				Str("message_type", logMessageType(message.Type))
			if !isDeletedMediaError(err) {
				if payloadShape := shape.JSON(message.Raw, 6); len(payloadShape) > 0 {
					evt = evt.Strs("payload_shape", payloadShape)
				}
			}
			evt.Msg("Using a Tumblr GIF notice because the media was unavailable")
		}
	}
	return &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{
		tumblrPostRefFailureNotice(message, "GIF", err),
	}}
}

func (tc *TumblrClient) fallbackTumblrPostRefMedia(message tumblr.Message, err error) *bridgev2.ConvertedMessage {
	if log := tc.log(); log != nil {
		if evt := log.Warn(); evt.Enabled() {
			evt = withTumblrErrorBody(evt.Err(err), err).
				Str("message_id_hash", logIdentifierHash(message.ID)).
				Str("message_type", logMessageType(message.Type))
			if !isDeletedMediaError(err) {
				if payloadShape := shape.JSON(message.Raw, 6); len(payloadShape) > 0 {
					evt = evt.Strs("payload_shape", payloadShape)
				}
			}
			evt.Msg("Using a Tumblr media notice because an ambiguous post could not be inspected")
		}
	}
	return &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{
		tumblrPostRefFailureNotice(message, "media", err),
	}}
}

func isDeletedMediaError(err error) bool {
	var downloadErr *tumblr.MediaDownloadError
	return errors.As(err, &downloadErr) &&
		(downloadErr.StatusCode == http.StatusNotFound || downloadErr.StatusCode == http.StatusGone)
}

func tumblrPostRefFailureNotice(message tumblr.Message, kind string, err error) *bridgev2.ConvertedMessagePart {
	body := "Could not load Tumblr " + kind
	var downloadErr *tumblr.MediaDownloadError
	if errors.As(err, &downloadErr) {
		body += ": " + downloadErr.Error()
	}
	if message.Post != nil {
		if postURL := message.Post.BestURL(); postURL != "" {
			body += "\n" + postURL
		}
	}
	return &bridgev2.ConvertedMessagePart{
		Type: event.EventMessage,
		Content: &event.MessageEventContent{
			MsgType: event.MsgNotice,
			Body:    body,
		},
		DBMetadata: &MessageMetadata{Type: msgconv.MessageMetadataType(message.Type)},
	}
}

func (tc *TumblrClient) convertTumblrImage(
	ctx context.Context,
	portal *bridgev2.Portal,
	intent bridgev2.MatrixAPI,
	client *tumblr.Client,
	message tumblr.Message,
	candidates []tumblr.ImageAsset,
	requiredMIMEType string,
	logicalIndex int,
	retryTransientDownloads bool,
) (*bridgev2.ConvertedMessagePart, bool, error) {
	if len(candidates) == 0 {
		return nil, true, fmt.Errorf("tumblr image has no downloadable candidates")
	}
	var roomID id.RoomID
	if portal != nil && portal.Portal != nil {
		roomID = portal.MXID
	}
	var firstTransientErr error
	var firstPermanentErr error
	retryableTransientFailure := false
	mismatchedCandidates := 0
	for candidateIndex, image := range candidates {
		content, mismatched := tc.directMediaContent(ctx, portal, client, image.URL, requiredMIMEType)
		if mismatched {
			mismatchedCandidates++
			continue
		}
		var downloaded tumblr.DownloadedImage
		var err error
		if content == nil {
			downloaded, err = tc.downloadTumblrImage(ctx, client, image.URL, retryTransientDownloads)
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil, false, ctx.Err()
			}
			candidateErr := fmt.Errorf("candidate %d download failed: %w", candidateIndex, err)
			if tumblr.IsPermanentMediaDownloadError(err) {
				if firstPermanentErr == nil {
					firstPermanentErr = candidateErr
				}
			} else {
				if firstTransientErr == nil {
					firstTransientErr = candidateErr
				}
				if !tumblr.IsServerMediaDownloadError(err) {
					retryableTransientFailure = true
				}
			}
			continue
		}
		if content == nil && requiredMIMEType != "" && downloaded.MIMEType != requiredMIMEType {
			mismatchedCandidates++
			continue
		}
		if content == nil {
			fileName := tumblrImageFileName(downloaded.MIMEType, logicalIndex)
			mxc, file, err := intent.UploadMedia(ctx, roomID, downloaded.Data, fileName, downloaded.MIMEType)
			if err != nil {
				if ctx.Err() != nil {
					return nil, false, ctx.Err()
				}
				return nil, false, &matrixMediaUploadError{err: err}
			}
			content = &event.MessageEventContent{URL: mxc, File: file, Info: &event.FileInfo{
				MimeType: downloaded.MIMEType, Size: len(downloaded.Data),
			}}
		}
		info := content.Info
		info.Width, info.Height = max(image.Width, 0), max(image.Height, 0)
		if info.MimeType == "image/gif" {
			info.IsAnimated = true
			info.MauGIF = true
		}
		eventType := event.EventMessage
		msgType := event.MsgImage
		if message.Type == tumblr.MessageTypeSticker {
			eventType = event.EventSticker
			msgType = event.CapMsgSticker
		}
		content.MsgType = msgType
		content.Body = tumblrImageFileName(info.MimeType, logicalIndex)
		content.FileName = content.Body
		return &bridgev2.ConvertedMessagePart{
			Type:       eventType,
			Content:    content,
			DBMetadata: &MessageMetadata{Type: msgconv.MessageMetadataType(message.Type)},
		}, false, nil
	}
	if firstTransientErr != nil {
		if retryTransientDownloads || retryableTransientFailure {
			return nil, false, fmt.Errorf("checked %d candidates: %w", len(candidates), firstTransientErr)
		}
		if mismatchedCandidates > 0 {
			return nil, true, fmt.Errorf("checked %d candidates: %w", len(candidates), errRequiredImageFormat)
		}
		return nil, true, fmt.Errorf("checked %d candidates: %w", len(candidates), firstTransientErr)
	}
	if firstPermanentErr != nil {
		return nil, true, fmt.Errorf("checked %d candidates: %w", len(candidates), firstPermanentErr)
	}
	if mismatchedCandidates == len(candidates) {
		return nil, true, fmt.Errorf("all %d candidates: %w", len(candidates), errRequiredImageFormat)
	}
	return nil, true, fmt.Errorf("tumblr image candidates produced no usable media")
}

func (tc *TumblrClient) downloadTumblrImage(
	ctx context.Context,
	client *tumblr.Client,
	url string,
	retryTransientDownloads bool,
) (tumblr.DownloadedImage, error) {
	downloaded, err := client.DownloadImage(ctx, url, tc.maxDownloadBytes())
	if retryTransientDownloads {
		return downloaded, err
	}
	for attempt := 1; attempt < backfillMediaServerErrorAttempts && tumblr.IsServerMediaDownloadError(err); attempt++ {
		timer := time.NewTimer(backfillMediaServerErrorDelay * time.Duration(attempt))
		select {
		case <-ctx.Done():
			timer.Stop()
			return tumblr.DownloadedImage{}, ctx.Err()
		case <-timer.C:
		}
		downloaded, err = client.DownloadImage(ctx, url, tc.maxDownloadBytes())
	}
	return downloaded, err
}

func tumblrImageFailureNotice(message tumblr.Message, index, total int) *bridgev2.ConvertedMessagePart {
	mediaType := "image"
	if message.Type == tumblr.MessageTypeSticker {
		mediaType = "sticker"
	}
	body := fmt.Sprintf("Could not load Tumblr %s", mediaType)
	if total > 1 {
		body = fmt.Sprintf("Could not load Tumblr %s %d of %d", mediaType, index+1, total)
	}
	return &bridgev2.ConvertedMessagePart{
		Type: event.EventMessage,
		Content: &event.MessageEventContent{
			MsgType: event.MsgNotice,
			Body:    body,
		},
		DBMetadata: &MessageMetadata{Type: msgconv.MessageMetadataType(message.Type)},
	}
}

func tumblrImagePartID(index int) networkid.PartID {
	if index == 0 {
		return ""
	}
	return networkid.PartID(fmt.Sprintf("image-%06d", index))
}

func tumblrImageFileName(mimeType string, index int) string {
	name := "tumblr-image"
	if index > 0 {
		name += fmt.Sprintf("-%06d", index)
	}
	return name + tumblr.CanonicalImageExtension(mimeType)
}

func (tc *TumblrClient) downloadMatrixImage(ctx context.Context, msg *bridgev2.MatrixMessage) (tumblr.ImageUpload, error) {
	if msg == nil || msg.Content == nil {
		return tumblr.ImageUpload{}, unsupportedMatrixMessageError(fmt.Errorf("image message content is missing"))
	}
	if msg.Content.URL == "" && (msg.Content.File == nil || msg.Content.File.URL == "") {
		return tumblr.ImageUpload{}, unsupportedMatrixMessageError(fmt.Errorf("image message is missing media"))
	}
	if msg.Portal == nil || msg.Portal.Bridge == nil || msg.Portal.Bridge.Bot == nil {
		return tumblr.ImageUpload{}, fmt.Errorf("matrix media downloader is not available")
	}
	if info := msg.Content.GetInfo(); info != nil && int64(info.Size) > tumblr.MaxUploadBytes(info.MimeType) {
		return tumblr.ImageUpload{}, tumblrUploadTooLargeError(info.MimeType)
	}

	requireRawGIF := msg.Content.GetCapMsgType() == event.CapMsgGIF
	data, err := downloadMatrixMediaBounded(ctx, msg.Portal.Bridge.Bot, msg.Content.URL, msg.Content.File, tumblr.DefaultMaxUploadBytes)
	if err != nil {
		if ctx.Err() != nil {
			return tumblr.ImageUpload{}, ctx.Err()
		}
		switch {
		case errors.Is(err, errMatrixImageTooLarge):
			return tumblr.ImageUpload{}, tumblrUploadTooLargeError("")
		default:
			return tumblr.ImageUpload{}, fmt.Errorf("%w: %v", bridgev2.ErrMediaDownloadFailed, err)
		}
	}
	mimeType, err := tumblr.SniffImageMIME(data)
	if err != nil {
		return tumblr.ImageUpload{}, fmt.Errorf("%w: Tumblr images must be JPEG, PNG, WebP, or GIF", bridgev2.ErrUnsupportedMediaType)
	}
	if requireRawGIF && mimeType != "image/gif" {
		return tumblr.ImageUpload{}, fmt.Errorf("%w: Tumblr GIFs must be raw GIF image files", bridgev2.ErrUnsupportedMediaType)
	}
	if int64(len(data)) > tumblr.MaxUploadBytes(mimeType) {
		return tumblr.ImageUpload{}, tumblrUploadTooLargeError(mimeType)
	}
	if tumblr.ImagePixelCount(data) > tumblr.MaxUploadPixels {
		return tumblr.ImageUpload{}, fmt.Errorf("%w: Tumblr images must be %.1f megapixels or smaller", bridgev2.ErrMediaTooLarge, float64(tumblr.MaxUploadPixels)/1e6)
	}
	return tumblr.ImageUpload{
		Data:        data,
		FileName:    msg.Content.GetFileName(),
		ContentType: mimeType,
	}, nil
}

func tumblrUploadTooLargeError(mimeType string) error {
	if mimeType == "image/gif" {
		return fmt.Errorf("%w: Tumblr GIFs must be %d MiB or smaller", bridgev2.ErrMediaTooLarge, tumblr.MaxGIFUploadBytes>>20)
	}
	return fmt.Errorf("%w: Tumblr images must be %d MiB or smaller", bridgev2.ErrMediaTooLarge, tumblr.DefaultMaxUploadBytes>>20)
}

func downloadMatrixMediaBounded(
	ctx context.Context,
	intent bridgev2.MatrixAPI,
	uri id.ContentURIString,
	file *event.EncryptedFileInfo,
	maxBytes int64,
) ([]byte, error) {
	var data []byte
	err := intent.DownloadMediaToFile(ctx, uri, file, false, func(download *os.File) error {
		if info, err := download.Stat(); err == nil && info.Size() > maxBytes {
			return errMatrixImageTooLarge
		}
		var err error
		data, err = io.ReadAll(io.LimitReader(download, maxBytes+1))
		if err != nil {
			return fmt.Errorf("read downloaded media: %w", err)
		}
		if int64(len(data)) > maxBytes {
			return errMatrixImageTooLarge
		}
		return nil
	})
	return data, err
}
