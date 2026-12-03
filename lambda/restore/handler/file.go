package handler

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	pennsievelog "github.com/pennsieve/packages-service/api/logging"
	"github.com/pennsieve/packages-service/api/models"
	"github.com/pennsieve/packages-service/api/store"
	"github.com/pennsieve/pennsieve-go-core/pkg/changelog"
	"github.com/pennsieve/pennsieve-go-core/pkg/models/packageInfo/packageState"
	"github.com/pennsieve/pennsieve-go-core/pkg/models/packageInfo/packageType"
	"strings"
)

type RestoredName struct {
	Value        string
	OriginalName string
}

// CollectionRestoredState: collections have no file to scan, so they come back READY.
const CollectionRestoredState = packageState.Ready

// FileRestoredState is the state a restored file package returns to. READY means the
// file has been cleared by the virus scanner, and a restored file was scanned when it
// was uploaded (scan-service writes scan_status even while a package is in the trash),
// so its source files' scan_status decides:
//
//   - clean, format_validated, unscanned (over the size cap), not_required → READY
//   - infected (any source file) → INFECTED (quarantined)
//   - anything else (pending, scanning, failed, no source file) → UPLOADED, still
//     waiting for its scan; scan-service moves it on when the verdict arrives.
func FileRestoredState(sourceFiles []store.File) packageState.State {
	if len(sourceFiles) == 0 {
		return packageState.Uploaded
	}
	cleared := true
	for _, f := range sourceFiles {
		switch f.ScanStatus {
		case "infected":
			return packageState.Infected
		case "clean", "format_validated", "unscanned", "not_required":
		default:
			cleared = false
		}
	}
	if cleared {
		return packageState.Ready
	}
	return packageState.Uploaded
}

var savepointReplacer = strings.NewReplacer(":", "", "-", "")

func (h *MessageHandler) handleFilePackage(ctx context.Context, orgId int, datasetId int64, restoreInfo models.RestorePackageInfo) ([]changelog.PackageRestoreEvent, error) {
	var changelogEvents []changelog.PackageRestoreEvent
	var restoredSize int64
	err := h.Store.SQLFactory.ExecStoreTx(ctx, orgId, func(sqlStore store.SQLStore) error {
		// mark any deleted ancestors as restoring
		var ancestors []models.RestorePackageInfo
		if restoreInfo.ParentId != nil {
			if a, err := sqlStore.TransitionAncestorPackageState(ctx, *restoreInfo.ParentId, packageState.Deleted, packageState.Restoring); err != nil {
				return h.errorf("error updating ancestors of %s to %s: %w", restoreInfo.NodeId, packageState.Restoring, err)
			} else {
				for _, p := range a {
					ancestors = append(ancestors, models.NewRestorePackageInfo(p))
				}
			}
		}
		// restore ancestors names
		for _, a := range ancestors {
			if restoredName, err := h.restoreName(ctx, a, sqlStore); err != nil {
				return h.errorf("error restoring name of ancestor %s of %s: %w", a.NodeId, restoreInfo.NodeId, err)
			} else {
				changelogEvents = append(changelogEvents, changelog.PackageRestoreEvent{
					Id:           a.Id,
					Name:         restoredName.Value,
					OriginalName: restoredName.OriginalName,
					NodeId:       a.NodeId})
			}
		}
		// restore name
		if restoredName, err := h.restoreName(ctx, restoreInfo, sqlStore); err != nil {
			return h.errorf("error restoring name of %s: %w", restoreInfo.NodeId, err)
		} else {
			changelogEvents = append(changelogEvents, changelog.PackageRestoreEvent{
				Id:           restoreInfo.Id,
				Name:         restoredName.Value,
				OriginalName: restoredName.OriginalName,
				NodeId:       restoreInfo.NodeId})
		}

		// restore S3 if necessary and clean up DynamoDB
		sourceFiles, err := sqlStore.GetSourceFilesByPackageId(ctx, restoreInfo.Id)
		if err != nil {
			return h.errorf("error looking up source files for package %s: %w", restoreInfo.NodeId, err)
		}
		isPublished, err := packageIsPublished(sourceFiles)
		if err != nil {
			return h.errorf("publish status error for package %s: %w", restoreInfo.NodeId, err)
		}
		if isPublished {
			sqlStore.LogInfoWithFields(pennsievelog.Fields{pennsievelog.KeyPackageNodeID: restoreInfo.NodeId}, "package is published; No S3 delete")
		} else {
			deleteMarkerResp, err := h.Store.NoSQL.GetDeleteMarkerVersions(ctx, &restoreInfo)
			if err != nil {
				return h.errorf("error getting delete record of %s: %w", restoreInfo.NodeId, err)
			}
			deleteMarker, ok := deleteMarkerResp[restoreInfo.NodeId]
			if !ok {
				return h.errorf("no delete record found for %v", restoreInfo)
			}
			sqlStore.LogInfoWithFields(pennsievelog.Fields{pennsievelog.KeyPackageNodeID: restoreInfo.NodeId, pennsievelog.KeyDeleteMarker: *deleteMarker}, "delete marker found")
			if missing := deleteMarker.MissingVersions(); len(missing) > 0 {
				return h.errorf("delete record of %s has no delete marker version for %d file(s), e.g. %s/%s", restoreInfo.NodeId, len(missing), missing[0].Bucket, missing[0].Key)
			}
			if deleteResponse, err := h.Store.Object.DeleteObjectsVersion(ctx, deleteMarker.AllObjects()...); err != nil {
				return h.errorf("error restoring S3 object %s: %w", deleteMarker, err)
			} else if len(deleteResponse.AWSErrors) > 0 {
				sqlStore.LogErrorWithFields(pennsievelog.Fields{pennsievelog.KeyPackageNodeID: restoreInfo.NodeId, pennsievelog.KeyS3Info: *deleteMarker}, "AWS error during S3 restore", deleteResponse.AWSErrors)
				return h.errorf("AWS error restoring S3 object %s: %v", *deleteMarker, deleteResponse.AWSErrors[0])
			}
		}
		if err = h.Store.NoSQL.RemoveDeleteRecords(ctx, []string{restoreInfo.NodeId}); err != nil {
			// Don't think this should cause the whole restore to fail
			sqlStore.LogErrorWithFields(pennsievelog.Fields{pennsievelog.KeyPackageNodeID: restoreInfo.NodeId, pennsievelog.KeyError: err}, "error removing delete record")
		}

		// capture size for post-commit storage update
		restoredSize = sourceFileSize(sourceFiles)
		sqlStore.LogInfo("restored size: ", restoredSize)

		// restore states
		stateRestores := make([]*models.RestorePackageInfo, len(ancestors)+1)
		stateRestores[0] = &restoreInfo
		for i, a := range ancestors {
			stateRestores[i+1] = &a
		}
		fileStates := map[string]packageState.State{restoreInfo.NodeId: FileRestoredState(sourceFiles)}
		if err = h.restoreStates(ctx, datasetId, stateRestores, fileStates, sqlStore); err != nil {
			return err
		}
		return nil
	})
	if err != nil {
		return changelogEvents, err
	}

	// Storage counters are updated outside the main tx so that row locks on the hot
	// organization_storage and dataset_storage rows are held only for the UPSERTs
	// themselves, not across S3/DynamoDB calls. Failures are logged but don't fail
	// the restore — consistent with prior best-effort semantics.
	simpleStore := h.Store.SQLFactory.NewSimpleStore(orgId)
	if storageErr := h.restoreStorage(ctx, int64(orgId), datasetId, restoreInfo, restoredSize, simpleStore); storageErr != nil {
		h.LogErrorWithFields(pennsievelog.Fields{pennsievelog.KeyPackageNodeID: restoreInfo.NodeId, pennsievelog.KeyError: storageErr}, "could not update storage after restore")
	}

	h.LogInfoWithFields(pennsievelog.Fields{pennsievelog.KeyPackageNodeID: restoreInfo.NodeId, pennsievelog.KeySize: restoredSize}, "restore complete")
	return changelogEvents, nil
}

func (h *MessageHandler) restoreName(ctx context.Context, restoreInfo models.RestorePackageInfo, store store.SQLStore) (*RestoredName, error) {
	originalName, err := GetOriginalName(restoreInfo.Name, restoreInfo.NodeId)
	if err != nil {
		return nil, err
	}
	savepoint := fmt.Sprintf("%s_svpt", savepointReplacer.Replace(restoreInfo.NodeId))
	if err = store.NewSavepoint(ctx, savepoint); err != nil {
		return nil, err
	}
	var retryCtx *RetryContex
	newName := originalName
	err = store.UpdatePackageName(ctx, restoreInfo.Id, originalName)
	for retryCtx = NewRetryContext(originalName, err); retryCtx.TryAgain; retryCtx.Update(err) {
		newName = retryCtx.Parts.Next()
		h.LogDebugWithFields(pennsievelog.Fields{pennsievelog.KeyPreviousError: retryCtx.Err, pennsievelog.KeyNewName: newName}, "retrying name update")
		if spErr := store.RollbackToSavepoint(ctx, savepoint); spErr != nil {
			return nil, spErr
		}
		err = store.UpdatePackageName(ctx, restoreInfo.Id, newName)
		h.LogDebugWithFields(pennsievelog.Fields{pennsievelog.KeyError: err, pennsievelog.KeyNewName: newName}, "retried name update")
	}
	if retryCtx.Err != nil {
		// The last UPDATE failed and the tx is aborted. Rollback so callers can
		// still see the real error instead of "current transaction is aborted".
		// Skip ReleaseSavepoint — it would fail on an aborted tx and mask the root cause.
		_ = store.RollbackToSavepoint(ctx, savepoint)
		return nil, retryCtx.Err
	}
	if err = store.ReleaseSavepoint(ctx, savepoint); err != nil {
		return nil, err
	}
	restoredName := RestoredName{Value: newName}
	if newName != originalName {
		restoredName.OriginalName = originalName
	}
	return &restoredName, nil
}

// restoreStates moves each package from RESTORING to its restored state: collections
// to CollectionRestoredState, file packages to fileStates[nodeId] (see
// FileRestoredState). A file package missing from fileStates goes to UPLOADED.
func (h *MessageHandler) restoreStates(ctx context.Context, datasetId int64, restoreInfos []*models.RestorePackageInfo, fileStates map[string]packageState.State, sqlStore store.SQLStore) error {
	if len(restoreInfos) == 0 {
		return nil
	}
	transitions := make([]store.PackageStateTransition, len(restoreInfos))
	for i, r := range restoreInfos {
		finalState := packageState.Uploaded
		if r.Type == packageType.Collection {
			finalState = CollectionRestoredState
		} else if s, ok := fileStates[r.NodeId]; ok {
			finalState = s
		}
		transitions[i] = store.PackageStateTransition{NodeId: r.NodeId, Expected: packageState.Restoring, Target: finalState}
	}
	_, err := sqlStore.TransitionPackageStateBulk(ctx, datasetId, transitions)
	if err != nil {
		return h.errorf("error restoring states: %w", err)
	}
	return nil
}

func (h *MessageHandler) restoreStorage(ctx context.Context, organizationId, datasetId int64, restoreInfo models.RestorePackageInfo, restoredSize int64, store store.SQLStore) error {
	if err := store.IncrementPackageStorage(ctx, restoreInfo.Id, restoredSize); err != nil {
		return fmt.Errorf("error incrementing package_storage for package %d by %d: %w", restoreInfo.Id, restoredSize, err)
	}
	if parentId := restoreInfo.ParentId; parentId != nil {
		if err := store.IncrementPackageStorageAncestors(ctx, *parentId, restoredSize); err != nil {
			return fmt.Errorf("error incrementing package_storage for ancestors of package %d by %d: %w", restoreInfo.Id, restoredSize, err)
		}
	}
	if err := store.IncrementDatasetStorage(ctx, datasetId, restoredSize); err != nil {
		return fmt.Errorf("error incrementing dataset_storage for dataset %d by %d: %w", datasetId, restoredSize, err)
	}
	if err := store.IncrementOrganizationStorage(ctx, organizationId, restoredSize); err != nil {
		return fmt.Errorf("error incrementing organization_storage for organization %d by %d: %w", organizationId, restoredSize, err)
	}
	return nil
}

func (h *MessageHandler) restoreStorages(ctx context.Context, organizationId, datasetId int64, fileInfos []RestoreFileInfo, store store.SQLStore) error {
	var totalSize int64
	sizeByParent := map[int64]int64{}
	for _, f := range fileInfos {
		size := sourceFileSize(f.SourceFiles)
		totalSize += size
		if f.ParentId != nil {
			sizeByParent[*f.ParentId] += size
		}
		if err := store.IncrementPackageStorage(ctx, f.Id, size); err != nil {
			return fmt.Errorf("error incrementing package_storage for package %d by %d: %w", f.Id, size, err)
		}
	}
	store.LogInfo("restored size: ", totalSize)
	for parentId, byParentSize := range sizeByParent {
		if err := store.IncrementPackageStorageAncestors(ctx, parentId, byParentSize); err != nil {
			return fmt.Errorf("error incrementing package_storage for package %d and ancestors by %d: %w", parentId, sizeByParent, err)
		}
	}
	if err := store.IncrementDatasetStorage(ctx, datasetId, totalSize); err != nil {
		return fmt.Errorf("error incrementing dataset_storage for dataset %d by %d: %w", datasetId, totalSize, err)
	}
	if err := store.IncrementOrganizationStorage(ctx, organizationId, totalSize); err != nil {
		return fmt.Errorf("error incrementing organization_storage for organization %d by %d: %w", organizationId, totalSize, err)
	}
	return nil
}

func (h *MessageHandler) parseSize(objInfo *store.S3ObjectInfo) int64 {
	size, err := objInfo.GetSize()
	if err != nil {
		h.LogErrorWithFields(pennsievelog.Fields{pennsievelog.KeyPackageNodeID: objInfo.NodeId, pennsievelog.KeyError: err}, "error parsing package size; using zero")
		size = 0
	}
	return size
}

type RetryContex struct {
	Parts    *NameParts
	Err      error
	TryAgain bool
}

func NewRetryContext(name string, err error) *RetryContex {
	retryCtx := &RetryContex{}
	if retryCtx = retryCtx.Update(err); retryCtx.TryAgain {
		retryCtx.Parts = NewNameParts(name)
	}
	return retryCtx
}

func (c *RetryContex) Update(err error) *RetryContex {
	if err != nil {
		if checkedError, ok := err.(models.PackageNameUniquenessError); ok {
			c.TryAgain = c.Parts == nil || c.Parts.More()
			c.Err = checkedError
		} else {
			c.TryAgain = false
			c.Err = err
		}
	} else {
		c.TryAgain = false
		c.Err = nil
	}
	return c
}

func DeletedNamePrefix(nodeId string) string {
	return fmt.Sprintf("__%s__%s_", packageState.Deleted, nodeId)
}

func GetOriginalName(deletedName, nodeId string) (string, error) {
	expectedPrefix := DeletedNamePrefix(nodeId)
	if !strings.HasPrefix(deletedName, expectedPrefix) {
		return "", fmt.Errorf("name: %s does not start with expected prefix: %s", deletedName, expectedPrefix)
	}
	return deletedName[len(expectedPrefix):], nil
}

type NameParts struct {
	Base  string
	Ext   string
	i     int
	limit int
	more  bool
}

func NewNameParts(name string) *NameParts {
	parts := NameParts{limit: 100, more: true}
	i := strings.LastIndexByte(name, '.')
	if i < 0 {
		parts.Base = name
		return &parts
	}
	parts.Base, parts.Ext = name[:i], name[i:]
	return &parts
}

func (p *NameParts) Next() string {
	p.i++
	if p.i < p.limit {
		return fmt.Sprintf("%s-restored_%d%s", p.Base, p.i, p.Ext)
	}
	p.more = false
	return fmt.Sprintf("%s-restored_%s%s", p.Base, uuid.NewString(), p.Ext)
}

func (p *NameParts) More() bool {
	return p.more
}

type RestoreFileInfo struct {
	*models.RestorePackageInfo
	SourceFiles []store.File
}

type RestoreFileInfos []RestoreFileInfo

func (fs RestoreFileInfos) AsPackageInfos() []*models.RestorePackageInfo {
	ps := make([]*models.RestorePackageInfo, len(fs))
	for i, f := range fs {
		ps[i] = f.RestorePackageInfo
	}
	return ps
}

func (fs RestoreFileInfos) PackageNodeIds() []string {
	os := make([]string, len(fs))
	for i, f := range fs {
		os[i] = f.RestorePackageInfo.NodeId
	}
	return os
}

func packageIsPublished(sourceFiles []store.File) (bool, error) {
	if len(sourceFiles) == 0 {
		return false, fmt.Errorf("non-collection package contains no source files")
	}
	isPublished := sourceFiles[0].IsPublished()
	for i := 1; i < len(sourceFiles); i++ {
		if isPublished != sourceFiles[i].IsPublished() {
			return false, fmt.Errorf("package contains a mix of published and unpublished source files")
		}
	}
	return isPublished, nil
}

func sourceFileSize(sourceFiles []store.File) int64 {
	var size int64
	for _, sourceFile := range sourceFiles {
		size += sourceFile.Size
	}
	return size
}
