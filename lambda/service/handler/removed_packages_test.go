package handler

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/pennsieve/packages-service/api/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// In these tests (packages from createTestPackages):
//   - a (5001) is live
//   - b (5002) is in the trash (state DELETED)
//   - c (5003) was replaced by a newer upload: state DELETING and
//     replaced_by_package_id = 5001, as the real replace path leaves it
const (
	removedTestPkgA = "N:package:test-pkg-a"
	removedTestPkgB = "N:package:test-pkg-b"
	removedTestPkgC = "N:package:test-pkg-c"
)

// trashPackage puts a package in the trash.
func trashPackage(t *testing.T, db *store.TestDB, packageID int) {
	t.Helper()
	_, err := db.DB.Exec(`UPDATE "2".packages SET state = 'DELETED' WHERE id = $1`, packageID)
	require.NoError(t, err)
}

// replacePackage marks a package as replaced by a newer upload, the way
// go-core's AddPackagesWithConflict does: state DELETING and replaced_by set.
func replacePackage(t *testing.T, db *store.TestDB, packageID, replacedByID int) {
	t.Helper()
	_, err := db.DB.Exec(`UPDATE "2".packages SET state = 'DELETING', replaced_by_package_id = $2 WHERE id = $1`, packageID, replacedByID)
	require.NoError(t, err)
}

// setupRemovedPackages creates packages a, b and c, then trashes b and marks c
// as replaced by a.
func setupRemovedPackages(t *testing.T) *store.TestDB {
	t.Helper()
	db := setupAssetsTestDB(t)
	createTestPackages(t, db, 2, 1)
	trashPackage(t, db, 5002)
	replacePackage(t, db, 5003, 5001)
	return db
}

// listWorkspaceAssets calls the authenticated GET /assets as a viewer and
// requires a 200.
func listWorkspaceAssets(t *testing.T, params map[string]string) listViewerAssetsResponse {
	t.Helper()
	req := newTestRequest("GET", "/assets", "removed-list", params, "")
	resp, err := NewHandler(req, assetsViewerClaims()).WithDefaultService().handle(context.Background())
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	var result listViewerAssetsResponse
	require.NoError(t, json.Unmarshal([]byte(resp.Body), &result))
	return result
}

// TestRemovedPackages_PackageModeHidesAssetWithRemovedLink checks that listing
// by a live package leaves out an asset that is also linked to a removed
// package, and keeps one linked to the live package only.
func TestRemovedPackages_PackageModeHidesAssetWithRemovedLink(t *testing.T) {
	db := setupRemovedPackages(t)
	liveOnlyID := insertDiscoverTestAsset(t, db, "linked-to-a", 1, "", 5001)
	insertDiscoverTestAsset(t, db, "linked-to-all", 0, "", 5001, 5002, 5003)

	result := listWorkspaceAssets(t, map[string]string{
		"dataset_id": assetsTestDatasetNodeID,
		"package_id": removedTestPkgA,
	})

	require.Equal(t, []string{liveOnlyID}, assetIDs(result))
	assert.Equal(t, []string{removedTestPkgA}, result.Assets[0].PackageIDs)
}

// TestRemovedPackages_ListByRemovedPackageIs404 checks that asking for the
// assets of a trashed or replaced package is a 404 (it exists, but is gone),
// not a 400.
func TestRemovedPackages_ListByRemovedPackageIs404(t *testing.T) {
	db := setupRemovedPackages(t)
	insertDiscoverTestAsset(t, db, "linked-to-b-and-c", 0, "", 5002, 5003)

	for name, packageNodeID := range map[string]string{
		"trashed":  removedTestPkgB,
		"replaced": removedTestPkgC,
	} {
		t.Run(name, func(t *testing.T) {
			req := newTestRequest("GET", "/assets", "removed-list-404",
				map[string]string{"dataset_id": assetsTestDatasetNodeID, "package_id": packageNodeID}, "")
			resp, err := NewHandler(req, assetsViewerClaims()).WithDefaultService().handle(context.Background())
			require.NoError(t, err)
			assert.Equal(t, http.StatusNotFound, resp.StatusCode, resp.Body)
		})
	}
}

// TestRemovedPackages_ListByUnknownPackageIs400 checks that a package node ID
// that does not exist is still a 400, so it is not confused with a removed one.
func TestRemovedPackages_ListByUnknownPackageIs400(t *testing.T) {
	setupRemovedPackages(t)

	req := newTestRequest("GET", "/assets", "removed-list-400",
		map[string]string{"dataset_id": assetsTestDatasetNodeID, "package_id": "N:package:does-not-exist"}, "")
	resp, err := NewHandler(req, assetsViewerClaims()).WithDefaultService().handle(context.Background())
	require.NoError(t, err)
	assert.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
}

// TestRemovedPackages_RestoreBringsLinksBack checks that the links of a trashed
// package are kept, so taking it out of the trash shows its assets again.
func TestRemovedPackages_RestoreBringsLinksBack(t *testing.T) {
	db := setupRemovedPackages(t)
	assetID := insertDiscoverTestAsset(t, db, "linked-to-a-and-b", 0, "", 5001, 5002)

	// While b is in the trash, the asset is hidden.
	before := listWorkspaceAssets(t, map[string]string{
		"dataset_id": assetsTestDatasetNodeID,
		"package_id": removedTestPkgA,
	})
	require.Empty(t, before.Assets)

	// Restore b.
	_, err := db.DB.Exec(`UPDATE "2".packages SET state = 'READY' WHERE id = 5002`)
	require.NoError(t, err)

	after := listWorkspaceAssets(t, map[string]string{
		"dataset_id": assetsTestDatasetNodeID,
		"package_id": removedTestPkgA,
	})
	require.Equal(t, []string{assetID}, assetIDs(after))
	assert.Equal(t, []string{removedTestPkgA, removedTestPkgB}, after.Assets[0].PackageIDs)
}

// TestRemovedPackages_DiscoverIgnoresRemoval checks that discover does not look
// at the package's state in the workspace: once published, a package that is
// later trashed or replaced still lists its asset and is still reported.
func TestRemovedPackages_DiscoverIgnoresRemoval(t *testing.T) {
	cases := map[string]func(t *testing.T, db *store.TestDB){
		"trashed":  func(t *testing.T, db *store.TestDB) { trashPackage(t, db, 5001) },
		"replaced": func(t *testing.T, db *store.TestDB) { replacePackage(t, db, 5001, 5002) },
	}
	for name, removeA := range cases {
		t.Run(name, func(t *testing.T) {
			db := setupAssetsTestDB(t)
			setupDiscoverStub(t, db)
			createTestPackages(t, db, 2, 1)
			assetID := insertDiscoverTestAsset(t, db, "thumb-a", 0, "", 5001)
			publishDiscoverVersion(t, db, 1, publishSucceededStatus, removedTestPkgA)

			removeA(t, db)

			result := listDiscoverAssets(t, map[string]string{"package_id": removedTestPkgA})
			require.Equal(t, []string{assetID}, assetIDs(result))
			assert.Equal(t, []string{removedTestPkgA}, result.Assets[0].PackageIDs)
		})
	}
}

// TestRemovedPackages_ScopeAll checks the authenticated scope=all list: an
// asset linked to any removed package is left out, even if it is also linked
// to a live one, while assets linked only to live packages and unlinked
// assets are kept.
func TestRemovedPackages_ScopeAll(t *testing.T) {
	db := setupRemovedPackages(t)

	// Newest first.
	unlinkedID := insertDiscoverTestAsset(t, db, "unlinked", 1, "")
	liveOnlyID := insertDiscoverTestAsset(t, db, "linked-to-a", 2, "", 5001)
	insertDiscoverTestAsset(t, db, "linked-to-a-and-b", 3, "", 5001, 5002)
	insertDiscoverTestAsset(t, db, "linked-to-b-and-c", 4, "", 5002, 5003)

	result := listWorkspaceAssets(t, map[string]string{
		"dataset_id": assetsTestDatasetNodeID,
		"scope":      "all",
	})

	require.Equal(t, []string{unlinkedID, liveOnlyID}, assetIDs(result))
	assert.Equal(t, []string{}, result.Assets[0].PackageIDs)
	assert.Equal(t, []string{removedTestPkgA}, result.Assets[1].PackageIDs)
}

// getAsset calls GET /assets/{id} as a viewer and returns the status and body.
func getAsset(t *testing.T, assetID string) (int, string) {
	t.Helper()
	req := newTestRequest("GET", "/assets/"+assetID, "removed-get",
		map[string]string{"dataset_id": assetsTestDatasetNodeID}, "")
	resp, err := NewHandler(req, assetsViewerClaims()).WithDefaultService().handle(context.Background())
	require.NoError(t, err)
	return resp.StatusCode, resp.Body
}

// removedLinkCases are assets linked to at least one removed package.
var removedLinkCases = []struct {
	name     string
	packages []int
}{
	{name: "trashed", packages: []int{5002}},
	{name: "replaced", packages: []int{5003}},
	{name: "trashed and replaced", packages: []int{5002, 5003}},
	{name: "live and trashed", packages: []int{5001, 5002}},
	{name: "live and replaced", packages: []int{5001, 5003}},
}

// TestRemovedPackages_AssetWithRemovedPackageIs404 checks that an asset linked
// to any removed package is gone, even if it is also linked to a live one:
// GET, PATCH and DELETE are 404, and PATCH and DELETE change nothing.
func TestRemovedPackages_AssetWithRemovedPackageIs404(t *testing.T) {
	for _, tc := range removedLinkCases {
		t.Run(tc.name+"/GET", func(t *testing.T) {
			db := setupRemovedPackages(t)
			assetID := insertDiscoverTestAsset(t, db, "removed-only", 0, "", tc.packages...)

			status, body := getAsset(t, assetID)
			assert.Equal(t, http.StatusNotFound, status, body)
		})

		t.Run(tc.name+"/PATCH", func(t *testing.T) {
			db := setupRemovedPackages(t)
			assetID := insertDiscoverTestAsset(t, db, "removed-only", 0, "", tc.packages...)

			status, body := sendAssetRequest(t, "PATCH", "/assets/"+assetID, updateViewerAssetRequest{
				Status:     strPtr("created"),
				PackageIDs: &[]string{},
			})

			assert.Equal(t, http.StatusNotFound, status, body)
			assert.Equal(t, tc.packages, storedLinks(t, db, assetID), "links must not change")
			var stored string
			require.NoError(t, db.DB.QueryRow(`SELECT status FROM "2".viewer_assets WHERE id = $1`, assetID).Scan(&stored))
			assert.Equal(t, "ready", stored, "status must not change")
		})

		t.Run(tc.name+"/DELETE", func(t *testing.T) {
			db := setupRemovedPackages(t)
			assetID := insertDiscoverTestAsset(t, db, "removed-only", 0, "", tc.packages...)

			req := newTestRequest("DELETE", "/assets/"+assetID, "removed-delete",
				map[string]string{"dataset_id": assetsTestDatasetNodeID}, "")
			resp, err := NewHandler(req, assetsEditorClaims()).WithDefaultService().handle(context.Background())
			require.NoError(t, err)

			assert.Equal(t, http.StatusNotFound, resp.StatusCode, resp.Body)
			var count int
			require.NoError(t, db.DB.QueryRow(`SELECT COUNT(*) FROM "2".viewer_assets WHERE id = $1`, assetID).Scan(&count))
			assert.Equal(t, 1, count, "the row must not be deleted")
		})
	}
}

// TestRemovedPackages_RestoreBringsAssetBack checks that an asset hidden
// because its package is in the trash shows again (GET is 200) once the
// package is restored, since its link was kept.
func TestRemovedPackages_RestoreBringsAssetBack(t *testing.T) {
	db := setupRemovedPackages(t)
	assetID := insertDiscoverTestAsset(t, db, "linked-to-b", 0, "", 5002)

	status, body := getAsset(t, assetID)
	require.Equal(t, http.StatusNotFound, status, body)

	_, err := db.DB.Exec(`UPDATE "2".packages SET state = 'READY' WHERE id = 5002`)
	require.NoError(t, err)

	status, body = getAsset(t, assetID)
	assert.Equal(t, http.StatusOK, status, body)
}

// TestRemovedPackages_RestoreAfterReplaceBringsAssetBack checks that restoring
// a replaced package brings its assets back. A restore moves the package out
// of the trash but leaves replaced_by_package_id set, so "removed" must go by
// state alone.
func TestRemovedPackages_RestoreAfterReplaceBringsAssetBack(t *testing.T) {
	db := setupRemovedPackages(t)
	assetID := insertDiscoverTestAsset(t, db, "linked-to-c", 0, "", 5003)

	// The replaced package reaches the trash (DELETED); its asset is gone.
	_, err := db.DB.Exec(`UPDATE "2".packages SET state = 'DELETED' WHERE id = 5003`)
	require.NoError(t, err)
	status, body := getAsset(t, assetID)
	require.Equal(t, http.StatusNotFound, status, body)

	// Restore it (DELETED -> RESTORING), with replaced_by_package_id still set.
	_, err = db.DB.Exec(`UPDATE "2".packages SET state = 'RESTORING' WHERE id = 5003`)
	require.NoError(t, err)

	status, body = getAsset(t, assetID)
	assert.Equal(t, http.StatusOK, status, body)
	var result getViewerAssetResponse
	require.NoError(t, json.Unmarshal([]byte(body), &result))
	assert.Equal(t, []string{removedTestPkgC}, result.Asset.PackageIDs)
}

// TestRemovedPackages_ScopeAllTotalCount checks that total_count leaves out
// assets linked to a removed package, the same as the list does.
func TestRemovedPackages_ScopeAllTotalCount(t *testing.T) {
	db := setupRemovedPackages(t)
	unlinkedID := insertDiscoverTestAsset(t, db, "unlinked", 1, "")
	insertDiscoverTestAsset(t, db, "removed-only", 2, "", 5002, 5003)
	insertDiscoverTestAsset(t, db, "live-and-removed", 3, "", 5001, 5002)
	insertDiscoverTestAsset(t, db, "live-only", 4, "", 5001)

	result := listWorkspaceAssets(t, map[string]string{
		"dataset_id": assetsTestDatasetNodeID,
		"scope":      "all",
		"limit":      "1",
	})

	require.Equal(t, []string{unlinkedID}, assetIDs(result))
	require.NotNil(t, result.TotalCount)
	assert.Equal(t, 2, *result.TotalCount, "only the unlinked and live-only assets count")
}

// storedLinks returns the package IDs an asset is linked to in the DB, sorted.
func storedLinks(t *testing.T, db *store.TestDB, assetID string) []int {
	t.Helper()
	rows, err := db.DB.Query(`SELECT package_id FROM "2".viewer_asset_packages WHERE viewer_asset_id = $1 ORDER BY package_id`, assetID)
	require.NoError(t, err)
	defer rows.Close()
	links := []int{}
	for rows.Next() {
		var id int
		require.NoError(t, rows.Scan(&id))
		links = append(links, id)
	}
	require.NoError(t, rows.Err())
	return links
}

// sendAssetRequest sends a POST or PATCH as an editor and returns the status and body.
func sendAssetRequest(t *testing.T, method, path string, body any) (int, string) {
	t.Helper()
	bodyJSON, err := json.Marshal(body)
	require.NoError(t, err)
	req := newTestRequest(method, path, "removed-write",
		map[string]string{"dataset_id": assetsTestDatasetNodeID}, string(bodyJSON))
	resp, err := NewHandler(req, assetsEditorClaims()).WithDefaultService().handle(context.Background())
	require.NoError(t, err)
	return resp.StatusCode, resp.Body
}

// TestRemovedPackages_CreateWithRemovedPackageIs404 checks that POST /assets
// linking a trashed or replaced package is a 404 naming it, and creates no asset.
func TestRemovedPackages_CreateWithRemovedPackageIs404(t *testing.T) {
	cases := []struct{ name, nodeID string }{
		{name: "trashed", nodeID: removedTestPkgB},
		{name: "replaced", nodeID: removedTestPkgC},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := setupRemovedPackages(t)

			status, body := sendAssetRequest(t, "POST", "/assets", createViewerAssetRequest{
				Name: "new-asset", AssetType: "thumb", PackageIDs: []string{removedTestPkgA, tc.nodeID},
			})

			assert.Equal(t, http.StatusNotFound, status, body)
			assert.Contains(t, body, tc.nodeID)
			assert.NotContains(t, body, removedTestPkgA, "only the removed package is named")

			var count int
			require.NoError(t, db.DB.QueryRow(`SELECT COUNT(*) FROM "2".viewer_assets`).Scan(&count))
			assert.Zero(t, count, "no asset should be created")
		})
	}
}

// TestRemovedPackages_ResolvePackageIDs checks the lookup POST and PATCH share:
// live packages resolve, unknown ones are skipped as before, and any removed
// package fails the whole call, naming every removed package. (POST can't run
// end to end here: it needs STS for the upload credentials.)
func TestRemovedPackages_ResolvePackageIDs(t *testing.T) {
	setupRemovedPackages(t)
	h := &ViewerAssetsHandler{}
	ctx := context.Background()

	ids, err := h.resolvePackageIDs(ctx, assetsTestOrgID, 1, []string{removedTestPkgA, "N:package:does-not-exist"})
	require.NoError(t, err)
	assert.Equal(t, []int64{5001}, ids)

	_, err = h.resolvePackageIDs(ctx, assetsTestOrgID, 1, []string{removedTestPkgC, removedTestPkgA, removedTestPkgB})
	assert.ErrorIs(t, err, errPackageRemoved)
	assert.ErrorContains(t, err, removedTestPkgB+", "+removedTestPkgC)
}

// TestRemovedPackages_PatchWithRemovedPackageIs404 checks that a PATCH linking a
// trashed or replaced package is a 404 and changes nothing: not the links, and
// not the other fields sent in the same request.
func TestRemovedPackages_PatchWithRemovedPackageIs404(t *testing.T) {
	cases := []struct{ name, nodeID string }{
		{name: "trashed", nodeID: removedTestPkgB},
		{name: "replaced", nodeID: removedTestPkgC},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db := setupRemovedPackages(t)
			assetID := insertDiscoverTestAsset(t, db, "linked-to-a", 0, "", 5001)

			status, body := sendAssetRequest(t, "PATCH", "/assets/"+assetID, updateViewerAssetRequest{
				Status:     strPtr("created"),
				PackageIDs: &[]string{tc.nodeID},
			})

			assert.Equal(t, http.StatusNotFound, status, body)
			assert.Contains(t, body, tc.nodeID)
			assert.Equal(t, []int{5001}, storedLinks(t, db, assetID), "links must not change")
			var stored string
			require.NoError(t, db.DB.QueryRow(`SELECT status FROM "2".viewer_assets WHERE id = $1`, assetID).Scan(&stored))
			assert.Equal(t, "ready", stored, "status must not change")
		})
	}
}

// TestRemovedPackages_PatchWithLivePackageWorks checks that linking a live
// package with PATCH still works.
func TestRemovedPackages_PatchWithLivePackageWorks(t *testing.T) {
	db := setupRemovedPackages(t)
	assetID := insertDiscoverTestAsset(t, db, "unlinked", 0, "")

	status, body := sendAssetRequest(t, "PATCH", "/assets/"+assetID, updateViewerAssetRequest{
		PackageIDs: &[]string{removedTestPkgA},
	})

	require.Equal(t, http.StatusOK, status, body)
	assert.Equal(t, []int{5001}, storedLinks(t, db, assetID))
}

// TestRemovedPackages_RenewUploadCredentialsIs404 checks that an uploading
// asset whose only package is trashed can't get fresh upload credentials,
// the same as GET returns 404 for it. Restoring the package allows it again.
func TestRemovedPackages_RenewUploadCredentialsIs404(t *testing.T) {
	db := setupRemovedPackages(t)
	stubUploadCredentials(t)
	assetID := insertUploadingAsset(t, db, 101, "created")
	_, err := db.DB.Exec(`INSERT INTO "2".viewer_asset_packages (viewer_asset_id, package_id) VALUES ($1, 5002)`, assetID)
	require.NoError(t, err)

	resp := renewUploadCredentials(t, http.MethodPost, assetID, assetsEditorClaims())
	assert.Equal(t, http.StatusNotFound, resp.StatusCode, resp.Body)

	_, err = db.DB.Exec(`UPDATE "2".packages SET state = 'READY' WHERE id = 5002`)
	require.NoError(t, err)
	resp = renewUploadCredentials(t, http.MethodPost, assetID, assetsEditorClaims())
	assert.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
}
