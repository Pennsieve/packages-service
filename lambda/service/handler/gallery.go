package handler

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-lambda-go/events"
	"github.com/lib/pq"
	"github.com/pennsieve/packages-service/api/logging"
	"github.com/pennsieve/pennsieve-go-core/pkg/authorizer"
	"github.com/pennsieve/pennsieve-go-core/pkg/models/packageInfo/packageType"
	"github.com/pennsieve/pennsieve-go-core/pkg/models/permissions"
)

const packageTagsTable = "package_tags"

// A package is in its dataset's gallery when it has a tag with this namespace and
// key. They are always kept and compared as two separate values.
const (
	galleryTagNamespace = "pennsieve"
	galleryTagKey       = "gallery"
)

// maxGalleryPackages is the most packages one gallery can hold.
const maxGalleryPackages = 50

// Why a package can't be put in the gallery.
const (
	// galleryReasonNotInDataset is an unknown package, or one from another dataset.
	galleryReasonNotInDataset = "not_in_dataset"
	galleryReasonCollection   = "collection"
	// galleryReasonRemoved is a package in the trash or replaced by a newer upload.
	galleryReasonRemoved = "removed"
)

// maxTagFieldLength is the size of the VARCHAR(255) namespace and key columns.
const maxTagFieldLength = 255

// GalleryHandler serves /gallery. It embeds ViewerAssetsHandler to look up
// datasets the same way /assets does.
type GalleryHandler struct {
	ViewerAssetsHandler
}

// Request/response types

type putGalleryRequest struct {
	// PackageIDs are package node IDs, in gallery order.
	PackageIDs []string `json:"package_ids"`
}

type galleryResponse struct {
	DatasetID string           `json:"dataset_id"`
	Namespace string           `json:"namespace"`
	Key       string           `json:"key"`
	Packages  []galleryPackage `json:"packages"`
}

type galleryPackage struct {
	PackageID string `json:"package_id"`
	Name      string `json:"name"`
	Position  int    `json:"position"`
	// CreatedBy is null once the user who added the package has been deleted.
	CreatedBy *int64 `json:"created_by"`
	CreatedAt string `json:"created_at"`
}

// galleryPackageError says why one package in a PUT was refused.
type galleryPackageError struct {
	PackageID string `json:"package_id"`
	Reason    string `json:"reason"`
}

// putGalleryErrorResponse is the 400 body of a PUT with packages that can't be added.
type putGalleryErrorResponse struct {
	Message string                `json:"message"`
	Errors  []galleryPackageError `json:"errors"`
}

// validateUserTag checks the namespace and key of a tag chosen by a user. The
// open user-tag endpoints don't exist yet; they must call this, so that a user
// can't write tags in the namespace reserved for the platform.
func validateUserTag(namespace, key string) error {
	if strings.ToLower(strings.TrimSpace(namespace)) == galleryTagNamespace {
		return fmt.Errorf("namespace %q is reserved", galleryTagNamespace)
	}
	if strings.TrimSpace(key) == "" {
		return errors.New("key is required")
	}
	// Count runes: VARCHAR(255) limits characters, not bytes.
	if utf8.RuneCountInString(namespace) > maxTagFieldLength {
		return fmt.Errorf("namespace can't be longer than %d characters", maxTagFieldLength)
	}
	if utf8.RuneCountInString(key) > maxTagFieldLength {
		return fmt.Errorf("key can't be longer than %d characters", maxTagFieldLength)
	}
	return nil
}

// Handlers

func (h *GalleryHandler) handleGetGallery(ctx context.Context) (*events.APIGatewayV2HTTPResponse, error) {
	if !authorizer.HasRole(*h.claims, permissions.ViewFiles) {
		return h.logAndBuildError("forbidden", http.StatusForbidden), nil
	}

	orgID := h.claims.OrgClaim.IntId
	datasetNodeID := h.queryParams["dataset_id"]

	datasetIntID, err := h.resolveDatasetID(ctx, orgID, datasetNodeID)
	if err != nil {
		return h.logAndBuildErrorCause("failed to resolve dataset", http.StatusBadRequest, err), nil
	}

	packages, err := loadGallery(ctx, PennsieveDB, orgID, datasetIntID)
	if err != nil {
		return h.logAndBuildErrorCause("failed to load gallery", http.StatusInternalServerError, err), nil
	}
	return h.buildGalleryResponse(datasetNodeID, packages)
}

func (h *GalleryHandler) handlePutGallery(ctx context.Context) (*events.APIGatewayV2HTTPResponse, error) {
	if !authorizer.HasRole(*h.claims, permissions.EditFiles) {
		return h.logAndBuildError("forbidden", http.StatusForbidden), nil
	}

	var req putGalleryRequest
	if err := json.Unmarshal([]byte(h.body), &req); err != nil {
		return h.logAndBuildError("invalid request body", http.StatusBadRequest), nil
	}
	if err := checkGalleryList(req.PackageIDs); err != nil {
		return h.logAndBuildError(err.Error(), http.StatusBadRequest), nil
	}

	orgID := h.claims.OrgClaim.IntId
	datasetNodeID := h.queryParams["dataset_id"]

	datasetIntID, err := h.resolveDatasetID(ctx, orgID, datasetNodeID)
	if err != nil {
		return h.logAndBuildErrorCause("failed to resolve dataset", http.StatusBadRequest, err), nil
	}

	packageIDs, refused, err := checkGalleryPackages(ctx, orgID, datasetIntID, req.PackageIDs)
	if err != nil {
		return h.logAndBuildErrorCause("failed to check gallery packages", http.StatusInternalServerError, err), nil
	}
	if len(refused) > 0 {
		return h.refuseGalleryPackages(orgID, datasetIntID, refused)
	}

	packages, err := replaceGallery(ctx, orgID, datasetIntID, h.claims.UserClaim.Id, packageIDs)
	if err != nil {
		return h.logAndBuildErrorCause("failed to save gallery", http.StatusInternalServerError, err), nil
	}
	return h.buildGalleryResponse(datasetNodeID, packages)
}

func (h *GalleryHandler) handleDeleteGallery(ctx context.Context) (*events.APIGatewayV2HTTPResponse, error) {
	if !authorizer.HasRole(*h.claims, permissions.EditFiles) {
		return h.logAndBuildError("forbidden", http.StatusForbidden), nil
	}

	orgID := h.claims.OrgClaim.IntId
	datasetNodeID := h.queryParams["dataset_id"]

	datasetIntID, err := h.resolveDatasetID(ctx, orgID, datasetNodeID)
	if err != nil {
		return h.logAndBuildErrorCause("failed to resolve dataset", http.StatusBadRequest, err), nil
	}

	packageNodeID := h.queryParams["package_id"]
	if packageNodeID == "" {
		return h.logAndBuildError("'package_id' is required", http.StatusBadRequest), nil
	}
	packageIntID, err := findPackageInDataset(ctx, orgID, datasetIntID, packageNodeID)
	if errors.Is(err, sql.ErrNoRows) {
		return h.logAndBuildError("package not found in dataset", http.StatusBadRequest), nil
	}
	if err != nil {
		return h.logAndBuildErrorCause("failed to find package", http.StatusInternalServerError, err), nil
	}

	if err := removeFromGallery(ctx, orgID, datasetIntID, packageIntID); err != nil {
		return h.logAndBuildErrorCause("failed to remove package from gallery", http.StatusInternalServerError, err), nil
	}
	return &events.APIGatewayV2HTTPResponse{StatusCode: http.StatusNoContent}, nil
}

// checkGalleryList checks a PUT's list before anything is looked up. A nil list
// means package_ids was missing or null: only an explicit [] may clear a gallery.
func checkGalleryList(packageNodeIDs []string) error {
	if packageNodeIDs == nil {
		return errors.New("'package_ids' is required")
	}
	if len(packageNodeIDs) > maxGalleryPackages {
		return fmt.Errorf("'package_ids' can't list more than %d packages", maxGalleryPackages)
	}
	seen := make(map[string]bool, len(packageNodeIDs))
	for _, nodeID := range packageNodeIDs {
		if seen[nodeID] {
			return errors.New("'package_ids' can't list the same package twice")
		}
		seen[nodeID] = true
	}
	return nil
}

// refuseGalleryPackages is the 400 for a PUT with packages that can't be added.
// It skips logAndBuildError because clients need to parse the list of failures.
func (h *GalleryHandler) refuseGalleryPackages(orgID, datasetIntID int64, refused []galleryPackageError) (*events.APIGatewayV2HTTPResponse, error) {
	const message = "some packages can't be added to the gallery"
	h.logger.LogErrorWithFields(logging.Fields{
		logging.KeyStatusCode:     http.StatusBadRequest,
		logging.KeyOrganizationID: orgID,
		logging.KeyDatasetID:      datasetIntID,
		logging.KeyCount:          len(refused),
		logging.KeyBody:           refused,
	}, message)
	return h.buildResponse(putGalleryErrorResponse{Message: message, Errors: refused}, http.StatusBadRequest)
}

// buildGalleryResponse is the 200 body of both GET and PUT.
func (h *GalleryHandler) buildGalleryResponse(datasetNodeID string, packages []galleryPackage) (*events.APIGatewayV2HTTPResponse, error) {
	return h.buildResponse(galleryResponse{
		DatasetID: datasetNodeID,
		Namespace: galleryTagNamespace,
		Key:       galleryTagKey,
		Packages:  packages,
	}, http.StatusOK)
}

// Database helpers

// queryer lets PUT read the gallery inside its transaction, and GET without one.
type queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// loadGallery returns the dataset's gallery in order, without removed packages.
// It never returns nil, so an empty gallery is [] in JSON.
func loadGallery(ctx context.Context, db queryer, orgID, datasetIntID int64) ([]galleryPackage, error) {
	// Positions are renumbered on read, so a hidden package leaves no hole.
	query := fmt.Sprintf(`
		SELECT p.node_id, p.name,
		       row_number() OVER (ORDER BY pt.position, p.id) AS gallery_position,
		       pt.created_by, pt.created_at
		FROM "%[1]d".%[2]s pt
		JOIN "%[1]d".packages p ON p.id = pt.package_id
		WHERE p.dataset_id = $1 AND pt.namespace = $2 AND pt.key = $3 AND %[3]s
		ORDER BY gallery_position
	`, orgID, packageTagsTable, livePackageSQL("p"))

	rows, err := db.QueryContext(ctx, query, datasetIntID, galleryTagNamespace, galleryTagKey)
	if err != nil {
		return nil, fmt.Errorf("failed to query gallery: %w", err)
	}
	defer rows.Close()

	packages := []galleryPackage{}
	for rows.Next() {
		var p galleryPackage
		var createdAt time.Time
		if err := rows.Scan(&p.PackageID, &p.Name, &p.Position, &p.CreatedBy, &createdAt); err != nil {
			return nil, fmt.Errorf("failed to scan gallery package: %w", err)
		}
		p.CreatedAt = createdAt.Format(time.RFC3339)
		packages = append(packages, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read gallery rows: %w", err)
	}
	return packages, nil
}

// checkedPackage is what PUT needs to know about a package in the dataset.
type checkedPackage struct {
	id          int64
	packageType string
	live        bool
}

// refusalReason says why the package can't be in the gallery, or "" if it can.
// Collection comes first: restoring a removed collection wouldn't help.
func (p checkedPackage) refusalReason() string {
	if p.packageType == packageType.Collection.String() {
		return galleryReasonCollection
	}
	if !p.live {
		return galleryReasonRemoved
	}
	return ""
}

// checkGalleryPackages returns the integer IDs of the packages that can be added,
// and why each of the others can't, both in request order.
func checkGalleryPackages(ctx context.Context, orgID, datasetIntID int64, packageNodeIDs []string) ([]int64, []galleryPackageError, error) {
	found, err := findPackagesToCheck(ctx, orgID, datasetIntID, packageNodeIDs)
	if err != nil {
		return nil, nil, err
	}

	// Never nil: pq sends a nil slice as NULL, and then clearing deletes nothing.
	packageIDs := make([]int64, 0, len(packageNodeIDs))
	var refused []galleryPackageError
	for _, nodeID := range packageNodeIDs {
		p, ok := found[nodeID]
		if !ok {
			refused = append(refused, galleryPackageError{PackageID: nodeID, Reason: galleryReasonNotInDataset})
			continue
		}
		if reason := p.refusalReason(); reason != "" {
			refused = append(refused, galleryPackageError{PackageID: nodeID, Reason: reason})
			continue
		}
		packageIDs = append(packageIDs, p.id)
	}
	return packageIDs, refused, nil
}

// findPackagesToCheck looks up the requested packages in the dataset, keyed by
// node ID. Unknown packages and other datasets' packages are not in the map.
func findPackagesToCheck(ctx context.Context, orgID, datasetIntID int64, packageNodeIDs []string) (map[string]checkedPackage, error) {
	query := fmt.Sprintf(`
		SELECT p.id, p.node_id, p.type, %[2]s
		FROM "%[1]d".packages p
		WHERE p.dataset_id = $1 AND p.node_id = ANY($2)
	`, orgID, livePackageSQL("p"))

	rows, err := PennsieveDB.QueryContext(ctx, query, datasetIntID, pq.Array(packageNodeIDs))
	if err != nil {
		return nil, fmt.Errorf("failed to query packages: %w", err)
	}
	defer rows.Close()

	found := map[string]checkedPackage{}
	for rows.Next() {
		var nodeID string
		var p checkedPackage
		if err := rows.Scan(&p.id, &nodeID, &p.packageType, &p.live); err != nil {
			return nil, fmt.Errorf("failed to scan package: %w", err)
		}
		found[nodeID] = p
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read packages: %w", err)
	}
	return found, nil
}

// findPackageInDataset returns the integer ID of a package in the dataset, in any
// state: a trashed package can still be taken out of the gallery.
// It returns sql.ErrNoRows when the dataset has no such package.
func findPackageInDataset(ctx context.Context, orgID, datasetIntID int64, packageNodeID string) (int64, error) {
	query := fmt.Sprintf(`SELECT id FROM "%d".packages WHERE node_id = $1 AND dataset_id = $2`, orgID)
	var id int64
	if err := PennsieveDB.QueryRowContext(ctx, query, packageNodeID, datasetIntID).Scan(&id); err != nil {
		return 0, fmt.Errorf("failed to find package: %w", err)
	}
	return id, nil
}

// replaceGallery makes the given packages, in order, the dataset's whole gallery,
// and returns it. It is read before the commit, under the lock, so it is exactly
// what this call wrote.
func replaceGallery(ctx context.Context, orgID, datasetIntID, userID int64, packageIDs []int64) ([]galleryPackage, error) {
	var packages []galleryPackage
	err := withGalleryLock(ctx, orgID, datasetIntID, func(tx *sql.Tx) error {
		if err := upsertGalleryRows(ctx, tx, orgID, datasetIntID, userID, packageIDs); err != nil {
			return err
		}
		if err := deleteUnlistedGalleryRows(ctx, tx, orgID, datasetIntID, packageIDs); err != nil {
			return err
		}
		var err error
		packages, err = loadGallery(ctx, tx, orgID, datasetIntID)
		return err
	})
	if err != nil {
		return nil, err
	}
	return packages, nil
}

// removeFromGallery takes one package out and closes the gap it leaves.
func removeFromGallery(ctx context.Context, orgID, datasetIntID, packageIntID int64) error {
	return withGalleryLock(ctx, orgID, datasetIntID, func(tx *sql.Tx) error {
		if err := deleteGalleryRow(ctx, tx, orgID, datasetIntID, packageIntID); err != nil {
			return err
		}
		return renumberGallery(ctx, tx, orgID, datasetIntID)
	})
}

// withGalleryLock runs write in a transaction that holds a lock on the dataset
// row, so two writers can't interleave their positions. It commits if write
// succeeds.
func withGalleryLock(ctx context.Context, orgID, datasetIntID int64, write func(*sql.Tx) error) error {
	tx, err := PennsieveDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("failed to begin gallery transaction: %w", err)
	}
	defer tx.Rollback() // does nothing after a commit

	// Not FOR UPDATE: that would also make adding packages to the dataset wait.
	query := fmt.Sprintf(`SELECT id FROM "%d".datasets WHERE id = $1 FOR NO KEY UPDATE`, orgID)
	var lockedID int64
	if err := tx.QueryRowContext(ctx, query, datasetIntID).Scan(&lockedID); err != nil {
		return fmt.Errorf("failed to lock dataset: %w", err)
	}

	if err := write(tx); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("failed to commit gallery transaction: %w", err)
	}
	return nil
}

// upsertGalleryRows gives each package its position in the list. A package that
// is already in the gallery keeps its created_at and created_by.
func upsertGalleryRows(ctx context.Context, tx *sql.Tx, orgID, datasetIntID, userID int64, packageIDs []int64) error {
	query := fmt.Sprintf(`
		INSERT INTO "%[1]d".%[2]s (package_id, namespace, key, position, created_by)
		SELECT p.id, $2::varchar, $3::varchar, wanted.position, $4::int
		FROM unnest($5::int[]) WITH ORDINALITY AS wanted(package_id, position)
		JOIN "%[1]d".packages p ON p.id = wanted.package_id
		WHERE p.dataset_id = $1
		ON CONFLICT (package_id, namespace, key) DO UPDATE SET position = EXCLUDED.position
	`, orgID, packageTagsTable)
	result, err := tx.ExecContext(ctx, query, datasetIntID, galleryTagNamespace, galleryTagKey, userID, pq.Array(packageIDs))
	if err != nil {
		return fmt.Errorf("failed to upsert gallery rows: %w", err)
	}
	written, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to count upserted gallery rows: %w", err)
	}
	// A package deleted since it was checked drops out of the join. Fail, so we
	// don't save a gallery that is missing it and has a gap in its positions.
	if written != int64(len(packageIDs)) {
		return fmt.Errorf("upserted %d gallery rows, expected %d", written, len(packageIDs))
	}
	return nil
}

// deleteUnlistedGalleryRows removes the dataset's gallery rows for packages not
// in keepIDs. An empty keepIDs removes them all; it must not be nil (NULL).
func deleteUnlistedGalleryRows(ctx context.Context, tx *sql.Tx, orgID, datasetIntID int64, keepIDs []int64) error {
	query := fmt.Sprintf(`
		DELETE FROM "%[1]d".%[2]s pt
		USING "%[1]d".packages p
		WHERE p.id = pt.package_id AND p.dataset_id = $1
		  AND pt.namespace = $2 AND pt.key = $3
		  AND pt.package_id <> ALL($4::int[])
	`, orgID, packageTagsTable)
	_, err := tx.ExecContext(ctx, query, datasetIntID, galleryTagNamespace, galleryTagKey, pq.Array(keepIDs))
	if err != nil {
		return fmt.Errorf("failed to delete old gallery rows: %w", err)
	}
	return nil
}

// deleteGalleryRow removes one package's gallery row, if it has one.
func deleteGalleryRow(ctx context.Context, tx *sql.Tx, orgID, datasetIntID, packageIntID int64) error {
	query := fmt.Sprintf(`
		DELETE FROM "%[1]d".%[2]s pt
		USING "%[1]d".packages p
		WHERE p.id = pt.package_id AND p.dataset_id = $1
		  AND pt.namespace = $2 AND pt.key = $3
		  AND pt.package_id = $4
	`, orgID, packageTagsTable)
	_, err := tx.ExecContext(ctx, query, datasetIntID, galleryTagNamespace, galleryTagKey, packageIntID)
	if err != nil {
		return fmt.Errorf("failed to delete gallery row: %w", err)
	}
	return nil
}

// renumberGallery sets the stored positions to 1..n, keeping the order. Trashed
// packages keep their row, so they are counted too.
func renumberGallery(ctx context.Context, tx *sql.Tx, orgID, datasetIntID int64) error {
	query := fmt.Sprintf(`
		UPDATE "%[1]d".%[2]s pt
		SET position = ranked.new_position
		FROM (
			SELECT t.package_id, row_number() OVER (ORDER BY t.position, t.package_id) AS new_position
			FROM "%[1]d".%[2]s t
			JOIN "%[1]d".packages p ON p.id = t.package_id
			WHERE p.dataset_id = $1 AND t.namespace = $2 AND t.key = $3
		) ranked
		WHERE pt.package_id = ranked.package_id AND pt.namespace = $2 AND pt.key = $3
	`, orgID, packageTagsTable)
	_, err := tx.ExecContext(ctx, query, datasetIntID, galleryTagNamespace, galleryTagKey)
	if err != nil {
		return fmt.Errorf("failed to renumber gallery: %w", err)
	}
	return nil
}
