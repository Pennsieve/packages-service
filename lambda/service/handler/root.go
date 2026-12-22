package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/aws/aws-lambda-go/events"
)

func (h *RequestHandler) handle(ctx context.Context) (*events.APIGatewayV2HTTPResponse, error) {

	switch h.path {
	case "/restore":
		restoreHandler := RestoreHandler{RequestHandler: *h}
		return restoreHandler.handle(ctx)
	case "/download-manifest":
		return downloadManifestGone(), nil
	case "/formats":
		formatsHandler := FormatsHandler{RequestHandler: *h}
		switch h.method {
		case http.MethodGet:
			return formatsHandler.handleGet(ctx)
		default:
			return h.logAndBuildError(fmt.Sprintf("method %s not allowed on /formats", h.method), http.StatusMethodNotAllowed), nil
		}
	case "/assets":
		assetsHandler := ViewerAssetsHandler{RequestHandler: *h}
		switch h.method {
		case http.MethodPost:
			return assetsHandler.handleCreate(ctx)
		case http.MethodGet:
			return assetsHandler.handleList(ctx)
		default:
			return h.logAndBuildError(fmt.Sprintf("method %s not allowed on /assets", h.method), http.StatusMethodNotAllowed), nil
		}
	case "/gallery":
		galleryHandler := GalleryHandler{ViewerAssetsHandler: ViewerAssetsHandler{RequestHandler: *h}}
		switch h.method {
		case http.MethodGet:
			return galleryHandler.handleGetGallery(ctx)
		case http.MethodPut:
			return galleryHandler.handlePutGallery(ctx)
		case http.MethodDelete:
			return galleryHandler.handleDeleteGallery(ctx)
		default:
			return h.logAndBuildError(fmt.Sprintf("method %s not allowed on /gallery", h.method), http.StatusMethodNotAllowed), nil
		}
	default:
		if strings.HasPrefix(h.path, "/assets/") {
			assetID := strings.TrimPrefix(h.path, "/assets/")
			assetsHandler := ViewerAssetsHandler{RequestHandler: *h}
			if id, ok := strings.CutSuffix(assetID, "/upload-credentials"); ok {
				if h.method != http.MethodPost {
					return h.logAndBuildError(fmt.Sprintf("method %s not allowed on /assets/{id}/upload-credentials", h.method), http.StatusMethodNotAllowed), nil
				}
				return assetsHandler.handleRenewUploadCredentials(ctx, id)
			}
			switch h.method {
			case http.MethodGet:
				return assetsHandler.handleGet(ctx, assetID)
			case http.MethodPatch:
				return assetsHandler.handleUpdate(ctx, assetID)
			case http.MethodDelete:
				return assetsHandler.handleDelete(ctx, assetID)
			default:
				return h.logAndBuildError(fmt.Sprintf("method %s not allowed on /assets/{id}", h.method), http.StatusMethodNotAllowed), nil
			}
		}
		return h.logAndBuildError("resource not found: "+h.path, http.StatusNotFound), nil
	}
}

// downloadManifestMovedMessage tells callers of the removed download manifest
// where downloads went. Same wording as pennsieve-api's 410.
const downloadManifestMovedMessage = "Downloads of workspace files moved to the download service (https://api2.pennsieve.io/downloads): use the Pennsieve agent, POST /downloads/files/url for one package's file, or POST /downloads/manifests for many. Large datasets are best analyzed where they are stored, with Pennsieve analysis and workflows."

// downloadManifestGone answers the removed POST /download-manifest. It signed
// links outside download-service, which caps and records workspace downloads.
func downloadManifestGone() *events.APIGatewayV2HTTPResponse {
	body, _ := json.Marshal(map[string]string{"message": downloadManifestMovedMessage})
	return buildResponseFromString(string(body), http.StatusGone)
}
