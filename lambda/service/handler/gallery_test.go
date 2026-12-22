package handler

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/pennsieve/packages-service/api/store"
	"github.com/pennsieve/pennsieve-go-core/pkg/authorizer"
	"github.com/pennsieve/pennsieve-go-core/pkg/models/role"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Packages the gallery tests use. A, B and C come from createTestPackages.
const (
	galleryPkgA          = "N:package:test-pkg-a"
	galleryPkgB          = "N:package:test-pkg-b"
	galleryPkgC          = "N:package:test-pkg-c"
	galleryPkgD          = "N:package:gallery-pkg-d"
	galleryCollectionPkg = "N:package:gallery-collection"
	galleryOtherPkg      = "N:package:gallery-other-dataset"
	galleryUnknownPkg    = "N:package:does-not-exist"
)

const (
	galleryPkgAID          = 5001
	galleryPkgBID          = 5002
	galleryPkgCID          = 5003
	galleryPkgDID          = 5004
	galleryCollectionPkgID = 5005
	galleryOtherPkgID      = 5100
)

const (
	galleryDatasetID      = 1
	galleryOtherDatasetID = 2
)

// galleryOldTime is a created_at that no test run could produce by itself.
const galleryOldTime = "2020-01-02 03:04:05"

// setupGalleryTestDB adds what the seed DB is missing for gallery tests: the
// package_tags table, user 101 (the editor claims' user), a collection, and a
// second dataset with a package in it.
func setupGalleryTestDB(t *testing.T) *store.TestDB {
	t.Helper()
	db := setupAssetsTestDB(t)

	// The final table shape: the original migration plus
	// pennsieve-db-migrations#30.
	execGallerySQL(t, db, `CREATE TABLE IF NOT EXISTS "2".package_tags (
		package_id INTEGER NOT NULL REFERENCES "2".packages(id) ON DELETE CASCADE,
		key        VARCHAR(255) NOT NULL,
		namespace  VARCHAR(255) NOT NULL DEFAULT '',
		value      JSONB,
		position   INTEGER,
		created_by INTEGER REFERENCES pennsieve.users(id) ON DELETE SET NULL,
		created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
		PRIMARY KEY (package_id, namespace, key),
		CONSTRAINT package_tags_key_normalized CHECK (key <> '' AND key = lower(btrim(key))),
		CONSTRAINT package_tags_namespace_normalized CHECK (namespace = lower(btrim(namespace))),
		CONSTRAINT package_tags_value_is_object CHECK (value IS NULL OR jsonb_typeof(value) = 'object')
	)`)

	result, err := db.DB.Exec(`INSERT INTO pennsieve.users (id, email, node_id)
		VALUES (101, 'gallery-test-101@pennsieve.com', 'N:user:test-101') ON CONFLICT (id) DO NOTHING`)
	require.NoError(t, err)
	addedUsers, err := result.RowsAffected()
	require.NoError(t, err)

	// Cleanups run last-in-first-out, so this runs before setupAssetsTestDB's
	// cleanup closes the DB.
	t.Cleanup(func() {
		_, err := db.DB.Exec(`DELETE FROM "2".package_tags`)
		assert.NoError(t, err)
		if addedUsers == 1 {
			_, err = db.DB.Exec(`DELETE FROM pennsieve.users WHERE id = 101`)
			assert.NoError(t, err)
		}
	})

	createTestPackages(t, db, 2, galleryDatasetID)
	insertGalleryPackage(t, db, galleryPkgDID, galleryDatasetID, galleryPkgD, "Image")
	insertGalleryPackage(t, db, galleryCollectionPkgID, galleryDatasetID, galleryCollectionPkg, "Collection")

	execGallerySQL(t, db, `INSERT INTO "2".datasets (id, name, state, node_id, created_at, updated_at, status_id,
		size, etag, description, license, tags, contributors, banner_id, readme_id)
		VALUES (2, 'Gallery Other Dataset', 'READY', 'N:dataset:gallery-other', NOW(), NOW(), 1, 0, NOW(),
		'', '', ARRAY[]::varchar[], ARRAY[]::varchar[], NULL, NULL)`)
	insertGalleryPackage(t, db, galleryOtherPkgID, galleryOtherDatasetID, galleryOtherPkg, "Image")

	return db
}

func execGallerySQL(t *testing.T, db *store.TestDB, query string, args ...any) {
	t.Helper()
	_, err := db.DB.Exec(query, args...)
	require.NoError(t, err)
}

func insertGalleryPackage(t *testing.T, db *store.TestDB, id, datasetID int, nodeID, packageType string) {
	t.Helper()
	execGallerySQL(t, db, `INSERT INTO "2".packages (id, name, type, state, dataset_id, node_id, owner_id, created_at, updated_at)
		VALUES ($1, $2, $3, 'READY', $4, $5, 1, NOW(), NOW())`,
		id, fmt.Sprintf("Gallery Package %d", id), packageType, datasetID, nodeID)
}

// restorePackage brings a trashed package back.
func restorePackage(t *testing.T, db *store.TestDB, packageID int) {
	t.Helper()
	execGallerySQL(t, db, `UPDATE "2".packages SET state = 'READY' WHERE id = $1`, packageID)
}

// seedTag inserts a tag row directly, created by user 1 at galleryOldTime, so a
// test can tell whether the code rewrote it.
func seedTag(t *testing.T, db *store.TestDB, packageID int, namespace, key string, position int) {
	t.Helper()
	execGallerySQL(t, db, `INSERT INTO "2".package_tags (package_id, namespace, key, position, created_by, created_at)
		VALUES ($1, $2, $3, $4, 1, $5)`, packageID, namespace, key, position, galleryOldTime)
}

func seedGalleryTag(t *testing.T, db *store.TestDB, packageID, position int) {
	t.Helper()
	seedTag(t, db, packageID, "pennsieve", "gallery", position)
}

type tagRow struct {
	PackageID int
	Namespace string
	Key       string
	Position  sql.NullInt64
	CreatedBy sql.NullInt64
	CreatedAt time.Time
}

// tagRows returns every package_tags row, for before-and-after comparisons.
func tagRows(t *testing.T, db *store.TestDB) []tagRow {
	t.Helper()
	rows, err := db.DB.Query(`SELECT package_id, namespace, key, position, created_by, created_at
		FROM "2".package_tags ORDER BY package_id, namespace, key`)
	require.NoError(t, err)
	defer rows.Close()

	var result []tagRow
	for rows.Next() {
		var r tagRow
		require.NoError(t, rows.Scan(&r.PackageID, &r.Namespace, &r.Key, &r.Position, &r.CreatedBy, &r.CreatedAt))
		result = append(result, r)
	}
	require.NoError(t, rows.Err())
	return result
}

// storedPositions returns the dataset's gallery as the table has it: package ID
// to position. GET renumbers on read, so it can't show what is stored.
func storedPositions(t *testing.T, db *store.TestDB, datasetID int) map[int]int {
	t.Helper()
	rows, err := db.DB.Query(`SELECT pt.package_id, pt.position FROM "2".package_tags pt
		JOIN "2".packages p ON p.id = pt.package_id
		WHERE p.dataset_id = $1 AND pt.namespace = 'pennsieve' AND pt.key = 'gallery'`, datasetID)
	require.NoError(t, err)
	defer rows.Close()

	positions := map[int]int{}
	for rows.Next() {
		var packageID, position int
		require.NoError(t, rows.Scan(&packageID, &position))
		positions[packageID] = position
	}
	require.NoError(t, rows.Err())
	return positions
}

// galleryCall sends one /gallery request for the test dataset. It doesn't fail
// the test itself, so it is safe to use from goroutines.
func galleryCall(method string, claims *authorizer.Claims, params map[string]string, body string) (*events.APIGatewayV2HTTPResponse, error) {
	query := map[string]string{"dataset_id": assetsTestDatasetNodeID}
	for name, value := range params {
		query[name] = value
	}
	req := newTestRequest(method, "/gallery", "gallery-test", query, body)
	return NewHandler(req, claims).WithDefaultService().handle(context.Background())
}

func sendGallery(t *testing.T, method string, claims *authorizer.Claims, params map[string]string, body string) *events.APIGatewayV2HTTPResponse {
	t.Helper()
	resp, err := galleryCall(method, claims, params, body)
	require.NoError(t, err)
	return resp
}

func putBody(t *testing.T, packageIDs ...string) string {
	t.Helper()
	if packageIDs == nil {
		packageIDs = []string{} // [] clears; null is a bad request
	}
	body, err := json.Marshal(map[string][]string{"package_ids": packageIDs})
	require.NoError(t, err)
	return string(body)
}

func decodeGallery(t *testing.T, resp *events.APIGatewayV2HTTPResponse) galleryResponse {
	t.Helper()
	require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
	var gallery galleryResponse
	require.NoError(t, json.Unmarshal([]byte(resp.Body), &gallery))
	return gallery
}

func getGallery(t *testing.T) galleryResponse {
	t.Helper()
	return decodeGallery(t, sendGallery(t, http.MethodGet, assetsViewerClaims(), nil, ""))
}

// putGallery replaces the gallery as an editor and requires a 200.
func putGallery(t *testing.T, packageIDs ...string) galleryResponse {
	t.Helper()
	return decodeGallery(t, sendGallery(t, http.MethodPut, assetsEditorClaims(), nil, putBody(t, packageIDs...)))
}

func deleteFromGallery(t *testing.T, packageID string) *events.APIGatewayV2HTTPResponse {
	t.Helper()
	return sendGallery(t, http.MethodDelete, assetsEditorClaims(), map[string]string{"package_id": packageID}, "")
}

// assertGallery checks that the gallery holds exactly these packages, in this
// order, at positions 1..n.
func assertGallery(t *testing.T, gallery galleryResponse, packageIDs ...string) {
	t.Helper()
	require.Len(t, gallery.Packages, len(packageIDs))
	for i, pkg := range gallery.Packages {
		assert.Equal(t, packageIDs[i], pkg.PackageID, "package at index %d", i)
		assert.Equal(t, i+1, pkg.Position, "position at index %d", i)
	}
}

func TestGallery_GetEmpty(t *testing.T) {
	setupGalleryTestDB(t)

	resp := sendGallery(t, http.MethodGet, assetsViewerClaims(), nil, "")

	gallery := decodeGallery(t, resp)
	assert.Equal(t, assetsTestDatasetNodeID, gallery.DatasetID)
	assert.Equal(t, "pennsieve", gallery.Namespace)
	assert.Equal(t, "gallery", gallery.Key)
	// [] rather than null, so clients can always loop over it.
	assert.Contains(t, resp.Body, `"packages":[]`)
}

func TestGallery_PutSetsPositionsInListOrder(t *testing.T) {
	db := setupGalleryTestDB(t)

	gallery := putGallery(t, galleryPkgC, galleryPkgA, galleryPkgB)

	assertGallery(t, gallery, galleryPkgC, galleryPkgA, galleryPkgB)
	assertGallery(t, getGallery(t), galleryPkgC, galleryPkgA, galleryPkgB)
	assert.Equal(t, map[int]int{galleryPkgCID: 1, galleryPkgAID: 2, galleryPkgBID: 3},
		storedPositions(t, db, galleryDatasetID))
}

func TestGallery_PutReorders(t *testing.T) {
	setupGalleryTestDB(t)
	putGallery(t, galleryPkgA, galleryPkgB, galleryPkgC)

	gallery := putGallery(t, galleryPkgB, galleryPkgC, galleryPkgA)

	assertGallery(t, gallery, galleryPkgB, galleryPkgC, galleryPkgA)
}

func TestGallery_PutDropsPackagesNotListed(t *testing.T) {
	db := setupGalleryTestDB(t)
	putGallery(t, galleryPkgA, galleryPkgB, galleryPkgC)

	gallery := putGallery(t, galleryPkgC, galleryPkgD)

	assertGallery(t, gallery, galleryPkgC, galleryPkgD)
	assert.Equal(t, map[int]int{galleryPkgCID: 1, galleryPkgDID: 2}, storedPositions(t, db, galleryDatasetID))
}

func TestGallery_PutEmptyListClears(t *testing.T) {
	db := setupGalleryTestDB(t)
	putGallery(t, galleryPkgA, galleryPkgB)

	gallery := putGallery(t)

	assert.Empty(t, gallery.Packages)
	assert.Empty(t, storedPositions(t, db, galleryDatasetID))
}

func TestGallery_PutTwiceChangesNothing(t *testing.T) {
	db := setupGalleryTestDB(t)
	first := putGallery(t, galleryPkgA, galleryPkgB)
	before := tagRows(t, db)

	second := putGallery(t, galleryPkgA, galleryPkgB)

	assert.Equal(t, first, second)
	assert.Equal(t, before, tagRows(t, db))
}

func TestGallery_PutRecordsWhoAdded(t *testing.T) {
	setupGalleryTestDB(t)

	gallery := putGallery(t, galleryPkgA)

	require.Len(t, gallery.Packages, 1)
	require.NotNil(t, gallery.Packages[0].CreatedBy)
	assert.Equal(t, int64(101), *gallery.Packages[0].CreatedBy)
}

// A reorder by someone else must not rewrite who added a package, or when.
func TestGallery_PutReorderKeepsCreatorAndTime(t *testing.T) {
	db := setupGalleryTestDB(t)
	seedGalleryTag(t, db, galleryPkgAID, 1)
	seedGalleryTag(t, db, galleryPkgBID, 2)

	gallery := putGallery(t, galleryPkgB, galleryPkgC, galleryPkgA)

	assertGallery(t, gallery, galleryPkgB, galleryPkgC, galleryPkgA)
	for _, i := range []int{0, 2} { // B and A, which were already there
		pkg := gallery.Packages[i]
		require.NotNil(t, pkg.CreatedBy)
		assert.Equal(t, int64(1), *pkg.CreatedBy, pkg.PackageID)
		assert.Equal(t, "2020-01-02T03:04:05Z", pkg.CreatedAt, pkg.PackageID)
	}
	require.NotNil(t, gallery.Packages[1].CreatedBy)
	assert.Equal(t, int64(101), *gallery.Packages[1].CreatedBy, "C is new")
}

// Made-up IDs are fine here: the count is checked before packages are looked up.
func TestGallery_PutMoreThan50Rejected(t *testing.T) {
	db := setupGalleryTestDB(t)
	putGallery(t, galleryPkgA)
	before := tagRows(t, db)
	ids := make([]string, 51)
	for i := range ids {
		ids[i] = fmt.Sprintf("N:package:made-up-%d", i)
	}

	resp := sendGallery(t, http.MethodPut, assetsEditorClaims(), nil, putBody(t, ids...))

	assert.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
	// A per-package list would mean the count check didn't stop it.
	assert.NotContains(t, resp.Body, "not_in_dataset")
	assert.Equal(t, before, tagRows(t, db))
}

func TestGallery_PutExactly50Accepted(t *testing.T) {
	db := setupGalleryTestDB(t)
	ids := make([]string, 50)
	for i := range ids {
		ids[i] = fmt.Sprintf("N:package:gallery-bulk-%d", i)
		insertGalleryPackage(t, db, 6000+i, galleryDatasetID, ids[i], "Image")
	}

	gallery := putGallery(t, ids...)

	assertGallery(t, gallery, ids...)
}

func TestGallery_PutDuplicateIDsRejected(t *testing.T) {
	db := setupGalleryTestDB(t)
	putGallery(t, galleryPkgA)
	before := tagRows(t, db)

	resp := sendGallery(t, http.MethodPut, assetsEditorClaims(), nil, putBody(t, galleryPkgB, galleryPkgC, galleryPkgB))

	assert.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
	assert.Equal(t, before, tagRows(t, db))
}

// Only an explicit [] may clear the gallery.
func TestGallery_PutBadBodyLeavesGalleryAlone(t *testing.T) {
	db := setupGalleryTestDB(t)
	putGallery(t, galleryPkgA, galleryPkgB)
	before := tagRows(t, db)

	for name, body := range map[string]string{
		"no package_ids":            `{}`,
		"misspelled field":          `{"packageIds": []}`,
		"null package_ids":          `{"package_ids": null}`,
		"invalid JSON":              `{"package_ids": [`,
		"empty body":                ``,
		"package_ids is not a list": `{"package_ids": "N:package:test-pkg-a"}`,
	} {
		t.Run(name, func(t *testing.T) {
			resp := sendGallery(t, http.MethodPut, assetsEditorClaims(), nil, body)

			assert.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
			assert.Equal(t, before, tagRows(t, db))
		})
	}
}

// Valid packages come first, so code that writes as it goes would be caught.
func TestGallery_PutReportsEveryFailureAndWritesNothing(t *testing.T) {
	db := setupGalleryTestDB(t)
	putGallery(t, galleryPkgA)
	trashPackage(t, db, galleryPkgCID)
	replacePackage(t, db, galleryPkgDID, galleryPkgAID)
	before := tagRows(t, db)

	resp := sendGallery(t, http.MethodPut, assetsEditorClaims(), nil, putBody(t,
		galleryPkgB, galleryPkgA,
		galleryOtherPkg, galleryCollectionPkg, galleryPkgC, galleryPkgD, galleryUnknownPkg))

	require.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
	var body putGalleryErrorResponse
	require.NoError(t, json.Unmarshal([]byte(resp.Body), &body), resp.Body)
	assert.Equal(t, "some packages can't be added to the gallery", body.Message)
	assert.ElementsMatch(t, []galleryPackageError{
		{PackageID: galleryOtherPkg, Reason: "not_in_dataset"},
		{PackageID: galleryCollectionPkg, Reason: "collection"},
		{PackageID: galleryPkgC, Reason: "removed"},
		{PackageID: galleryPkgD, Reason: "removed"},
		{PackageID: galleryUnknownPkg, Reason: "not_in_dataset"},
	}, body.Errors)
	assert.Equal(t, before, tagRows(t, db))
}

// PUT checks the packages before it writes, so one can be hard-deleted in
// between. That race can't be triggered through the route, so this calls
// replaceGallery directly with an ID that isn't in packages.
func TestGallery_ReplaceFailsWhenAPackageIsGone(t *testing.T) {
	db := setupGalleryTestDB(t)
	seedGalleryTag(t, db, galleryPkgAID, 1)
	seedGalleryTag(t, db, galleryPkgBID, 2)
	before := tagRows(t, db)
	const deletedID = 999999

	// The list adds C, moves A and drops B, so any partial write would show.
	_, err := replaceGallery(context.Background(), assetsTestOrgID, galleryDatasetID, 101,
		[]int64{galleryPkgCID, deletedID, galleryPkgAID})

	assert.Error(t, err)
	assert.Equal(t, before, tagRows(t, db))
}

func TestGallery_ViewerCannotChange(t *testing.T) {
	db := setupGalleryTestDB(t)
	putGallery(t, galleryPkgA)
	before := tagRows(t, db)

	put := sendGallery(t, http.MethodPut, assetsViewerClaims(), nil, putBody(t, galleryPkgB))
	del := sendGallery(t, http.MethodDelete, assetsViewerClaims(), map[string]string{"package_id": galleryPkgA}, "")

	assert.Equal(t, http.StatusForbidden, put.StatusCode, put.Body)
	assert.Equal(t, http.StatusForbidden, del.StatusCode, del.Body)
	assert.Equal(t, before, tagRows(t, db))
}

func TestGallery_ViewerCanGet(t *testing.T) {
	setupGalleryTestDB(t)
	putGallery(t, galleryPkgA)

	assertGallery(t, getGallery(t), galleryPkgA)
}

func TestGallery_GetWithoutViewPermission(t *testing.T) {
	setupGalleryTestDB(t)
	claims := assetsViewerClaims()
	claims.DatasetClaim.Role = role.None

	resp := sendGallery(t, http.MethodGet, claims, nil, "")

	assert.Equal(t, http.StatusForbidden, resp.StatusCode, resp.Body)
}

func TestGallery_DeleteClosesTheGap(t *testing.T) {
	setupGalleryTestDB(t)
	putGallery(t, galleryPkgA, galleryPkgB, galleryPkgC)

	resp := deleteFromGallery(t, galleryPkgB)

	require.Equal(t, http.StatusNoContent, resp.StatusCode, resp.Body)
	assertGallery(t, getGallery(t), galleryPkgA, galleryPkgC)
}

func TestGallery_DeleteRenumbersStoredPositions(t *testing.T) {
	db := setupGalleryTestDB(t)
	putGallery(t, galleryPkgA, galleryPkgB, galleryPkgC, galleryPkgD)

	resp := deleteFromGallery(t, galleryPkgB)

	require.Equal(t, http.StatusNoContent, resp.StatusCode, resp.Body)
	assert.Equal(t, map[int]int{galleryPkgAID: 1, galleryPkgCID: 2, galleryPkgDID: 3},
		storedPositions(t, db, galleryDatasetID))
}

func TestGallery_DeleteNotInGalleryIsNoContent(t *testing.T) {
	db := setupGalleryTestDB(t)
	putGallery(t, galleryPkgA)
	before := tagRows(t, db)

	resp := deleteFromGallery(t, galleryPkgB)

	assert.Equal(t, http.StatusNoContent, resp.StatusCode, resp.Body)
	assert.Equal(t, before, tagRows(t, db))
}

func TestGallery_DeleteTrashedPackage(t *testing.T) {
	db := setupGalleryTestDB(t)
	putGallery(t, galleryPkgA, galleryPkgB)
	trashPackage(t, db, galleryPkgAID)

	resp := deleteFromGallery(t, galleryPkgA)

	require.Equal(t, http.StatusNoContent, resp.StatusCode, resp.Body)
	assert.Equal(t, map[int]int{galleryPkgBID: 1}, storedPositions(t, db, galleryDatasetID))
	// Restoring must not bring it back to the gallery.
	restorePackage(t, db, galleryPkgAID)
	assertGallery(t, getGallery(t), galleryPkgB)
}

// A replaced package is removed too, and is still in the dataset.
func TestGallery_DeleteReplacedPackage(t *testing.T) {
	db := setupGalleryTestDB(t)
	putGallery(t, galleryPkgA, galleryPkgB)
	replacePackage(t, db, galleryPkgAID, galleryPkgCID)

	resp := deleteFromGallery(t, galleryPkgA)

	require.Equal(t, http.StatusNoContent, resp.StatusCode, resp.Body)
	assert.Equal(t, map[int]int{galleryPkgBID: 1}, storedPositions(t, db, galleryDatasetID))
}

func TestGallery_DeleteBadPackageRejected(t *testing.T) {
	db := setupGalleryTestDB(t)
	putGallery(t, galleryPkgA)
	seedGalleryTag(t, db, galleryOtherPkgID, 1)
	before := tagRows(t, db)

	for name, params := range map[string]map[string]string{
		"package in another dataset": {"package_id": galleryOtherPkg},
		"unknown package":            {"package_id": galleryUnknownPkg},
		"no package_id":              nil,
	} {
		t.Run(name, func(t *testing.T) {
			resp := sendGallery(t, http.MethodDelete, assetsEditorClaims(), params, "")

			assert.Equal(t, http.StatusBadRequest, resp.StatusCode, resp.Body)
			assert.Equal(t, before, tagRows(t, db))
		})
	}
}

func TestGallery_GetLeavesOutRemovedPackages(t *testing.T) {
	db := setupGalleryTestDB(t)
	putGallery(t, galleryPkgA, galleryPkgB, galleryPkgC, galleryPkgD)

	trashPackage(t, db, galleryPkgAID)
	replacePackage(t, db, galleryPkgCID, galleryPkgBID)

	// The survivors are numbered 1..n, with no hole where the others were.
	assertGallery(t, getGallery(t), galleryPkgB, galleryPkgD)
}

func TestGallery_RestoredPackageComesBack(t *testing.T) {
	db := setupGalleryTestDB(t)
	putGallery(t, galleryPkgA, galleryPkgB, galleryPkgC)
	trashPackage(t, db, galleryPkgBID)
	assertGallery(t, getGallery(t), galleryPkgA, galleryPkgC)

	restorePackage(t, db, galleryPkgBID)

	assertGallery(t, getGallery(t), galleryPkgA, galleryPkgB, galleryPkgC)
}

// Pins the field names, the timestamp format, and that namespace and key are
// never joined.
func TestGallery_ResponseShape(t *testing.T) {
	db := setupGalleryTestDB(t)
	seedGalleryTag(t, db, galleryPkgAID, 1)
	want := fmt.Sprintf(`{
		"dataset_id": %q,
		"namespace": "pennsieve",
		"key": "gallery",
		"packages": [{"package_id": %q, "name": "Test Package 0", "position": 1,
			"created_by": 1, "created_at": "2020-01-02T03:04:05Z"}]
	}`, assetsTestDatasetNodeID, galleryPkgA)

	get := sendGallery(t, http.MethodGet, assetsViewerClaims(), nil, "")
	put := sendGallery(t, http.MethodPut, assetsEditorClaims(), nil, putBody(t, galleryPkgA))

	for _, resp := range []*events.APIGatewayV2HTTPResponse{get, put} {
		require.Equal(t, http.StatusOK, resp.StatusCode, resp.Body)
		assert.JSONEq(t, want, resp.Body)
		assert.NotContains(t, resp.Body, "pennsieve:gallery")
	}
}

// A user's tag that only looks like the gallery tag is not the gallery tag.
func TestGallery_GetIgnoresOtherTagsAndDatasets(t *testing.T) {
	db := setupGalleryTestDB(t)
	seedTag(t, db, galleryPkgAID, "", "gallery", 1)
	seedTag(t, db, galleryPkgBID, "pennsieve", "other", 1)
	seedTag(t, db, galleryPkgCID, "lab", "gallery", 1)
	seedGalleryTag(t, db, galleryOtherPkgID, 1)

	assert.Empty(t, getGallery(t).Packages)
}

func TestGallery_ChangesStayInTheirDatasetAndTag(t *testing.T) {
	db := setupGalleryTestDB(t)
	seedGalleryTag(t, db, galleryOtherPkgID, 7)
	seedTag(t, db, galleryPkgAID, "", "gallery", 9)
	seedTag(t, db, galleryPkgAID, "pennsieve", "other", 9)
	seedTag(t, db, galleryPkgBID, "lab", "gallery", 9)
	untouched := tagRows(t, db)

	// Every kind of write: add, reorder, delete one, clear.
	putGallery(t, galleryPkgA, galleryPkgB, galleryPkgC)
	putGallery(t, galleryPkgC, galleryPkgB, galleryPkgA)
	resp := deleteFromGallery(t, galleryPkgA)
	require.Equal(t, http.StatusNoContent, resp.StatusCode, resp.Body)
	putGallery(t)

	assert.Equal(t, untouched, tagRows(t, db))
}

// putConcurrently sends all the PUTs at once and requires every one to succeed.
func putConcurrently(t *testing.T, orders [][]string) {
	t.Helper()
	bodies := make([]string, len(orders))
	for i, order := range orders {
		bodies[i] = putBody(t, order...)
	}
	responses := make([]*events.APIGatewayV2HTTPResponse, len(orders))
	errs := make([]error, len(orders))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range orders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			responses[i], errs[i] = galleryCall(http.MethodPut, assetsEditorClaims(), nil, bodies[i])
		}()
	}
	close(start)
	wg.Wait()

	for i := range orders {
		require.NoError(t, errs[i])
		require.Equal(t, http.StatusOK, responses[i].StatusCode, responses[i].Body)
	}
}

// The gallery must end up as exactly one of the submitted lists: a mix would
// leave duplicate positions, gaps or extra packages.
func TestGallery_ConcurrentPuts(t *testing.T) {
	for name, orders := range map[string][][]string{
		"same packages, different orders": {
			{galleryPkgA, galleryPkgB, galleryPkgC, galleryPkgD},
			{galleryPkgD, galleryPkgC, galleryPkgB, galleryPkgA},
			{galleryPkgB, galleryPkgD, galleryPkgA, galleryPkgC},
			{galleryPkgC, galleryPkgA, galleryPkgD, galleryPkgB},
		},
		// Without the dataset lock, neither PUT sees the other's new rows to
		// delete them.
		"different packages": {
			{galleryPkgA, galleryPkgB},
			{galleryPkgC, galleryPkgD},
		},
	} {
		t.Run(name, func(t *testing.T) {
			db := setupGalleryTestDB(t)
			packageIDs := map[string]int{
				galleryPkgA: galleryPkgAID, galleryPkgB: galleryPkgBID,
				galleryPkgC: galleryPkgCID, galleryPkgD: galleryPkgDID,
			}
			var allowed []map[int]int
			for _, order := range orders {
				positions := map[int]int{}
				for i, nodeID := range order {
					positions[packageIDs[nodeID]] = i + 1
				}
				allowed = append(allowed, positions)
			}

			// A race doesn't show every time, so try several times from empty.
			for round := range 20 {
				putGallery(t)
				putConcurrently(t, orders)
				require.Contains(t, allowed, storedPositions(t, db, galleryDatasetID), "round %d", round)
			}
		})
	}
}

func TestValidateUserTag(t *testing.T) {
	// é is two bytes in UTF-8; the columns count characters.
	longest := strings.Repeat("é", 255)

	for name, tc := range map[string]struct {
		namespace, key string
		valid          bool
	}{
		"no namespace":                  {"", "favorite", true},
		"user namespace":                {"lab", "favorite", true},
		"gallery key, other namespace":  {"lab", "gallery", true},
		"255 multi-byte characters":     {longest, longest, true},
		"reserved namespace":            {"pennsieve", "gallery", false},
		"reserved, capitals and spaces": {" Pennsieve ", "favorite", false},
		"reserved, upper case":          {"PENNSIEVE", "favorite", false},
		"empty key":                     {"lab", "", false},
		"key of only spaces":            {"lab", "   ", false},
		"256 character key":             {"lab", strings.Repeat("a", 256), false},
		"256 character namespace":       {strings.Repeat("a", 256), "favorite", false},
	} {
		t.Run(name, func(t *testing.T) {
			err := validateUserTag(tc.namespace, tc.key)
			if tc.valid {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}
