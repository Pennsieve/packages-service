package store

import (
	"context"
	"fmt"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/pennsieve/packages-service/api/logging"
	"github.com/pennsieve/packages-service/api/models"
	"math/rand"
	"strconv"
	"time"
)

const (
	maxGetItemBatch             = 100
	maxWriteItemBatch           = 25
	DeleteRecordTableNameEnvKey = "DELETE_RECORD_DYNAMODB_TABLE_NAME"
)

var (
	// PackageFiles lists a multi-file package's other files (process-jobs-
	// service writes it for packages with more than one file). Without it a
	// multi-file package restores only its first file.
	deleteMarkerVersionProjection = "NodeId, S3Bucket, S3Key, S3ObjectVersion, ObjectSize, PackageFiles"
)

type DynamoDBStore struct {
	Client                *dynamodb.Client
	deleteRecordTableName string
}

func NewDynamoDBStore(client *dynamodb.Client, deleteRecordTableName string) *DynamoDBStore {
	return &DynamoDBStore{Client: client, deleteRecordTableName: deleteRecordTableName}
}

func (d *DynamoDBStore) WithLogging(log *logging.Log) NoSQLStore {
	return &dynamodbStore{
		DynamoDBStore: d,
		Log:           log,
	}
}

type dynamodbStore struct {
	*DynamoDBStore
	*logging.Log
}

type S3ObjectInfo struct {
	NodeId    string `dynamodbav:"NodeId"`
	Bucket    string `dynamodbav:"S3Bucket"`
	Key       string `dynamodbav:"S3Key"`
	VersionId string `dynamodbav:"S3ObjectVersion,omitempty"`
	Size      string `dynamodbav:"ObjectSize"`
	// PackageFiles are the package's other files, each with its own delete
	// marker version. Empty for single-file packages.
	PackageFiles []PackageFile `dynamodbav:"PackageFiles,omitempty"`
}

// PackageFile is one entry of a delete record's PackageFiles list.
type PackageFile struct {
	Bucket    string `dynamodbav:"S3Bucket"`
	Key       string `dynamodbav:"S3Key"`
	VersionId string `dynamodbav:"S3ObjectVersion,omitempty"`
}

// AllObjects returns the delete record's primary object followed by one
// S3ObjectInfo per PackageFiles entry, all carrying the package's NodeId, so
// a restore removes every file's delete marker, not just the first.
func (o *S3ObjectInfo) AllObjects() []S3ObjectInfo {
	all := make([]S3ObjectInfo, 0, 1+len(o.PackageFiles))
	primary := *o
	primary.PackageFiles = nil
	all = append(all, primary)
	for _, f := range o.PackageFiles {
		all = append(all, S3ObjectInfo{NodeId: o.NodeId, Bucket: f.Bucket, Key: f.Key, VersionId: f.VersionId})
	}
	return all
}

// MissingVersions returns the objects in AllObjects with no delete marker
// version. Restoring those cannot remove their marker, so the restore must
// fail rather than mark the package READY with files still hidden.
func (o *S3ObjectInfo) MissingVersions() []S3ObjectInfo {
	var missing []S3ObjectInfo
	for _, obj := range o.AllObjects() {
		if obj.VersionId == "" {
			missing = append(missing, obj)
		}
	}
	return missing
}

func (o *S3ObjectInfo) GetSize() (int64, error) {
	if len(o.Size) == 0 {
		return 0, nil
	}
	size, err := strconv.ParseInt(o.Size, 10, 64)
	if err != nil {
		return 0, err
	}
	return size, nil
}

type GetDeleteMarkerVersionsResponse map[string]*S3ObjectInfo

type NoSQLStore interface {
	GetDeleteMarkerVersions(ctx context.Context, restoring ...*models.RestorePackageInfo) (GetDeleteMarkerVersionsResponse, error)
	RemoveDeleteRecords(ctx context.Context, restoringNodeIds []string) error
	logging.Logger
}

func (d *dynamodbStore) GetDeleteMarkerVersions(ctx context.Context, restoring ...*models.RestorePackageInfo) (GetDeleteMarkerVersionsResponse, error) {
	deleteMarkerVersions := GetDeleteMarkerVersionsResponse{}
	for i := 0; i < len(restoring); i += maxGetItemBatch {
		j := min(i+maxGetItemBatch, len(restoring))
		batch := restoring[i:j]
		keys := make([]map[string]types.AttributeValue, len(batch))
		for i, r := range batch {
			keys[i] = map[string]types.AttributeValue{"NodeId": &types.AttributeValueMemberS{Value: r.NodeId}}
		}
		items, err := d.getBatchItemsSingleTable(ctx, d.deleteRecordTableName, &deleteMarkerVersionProjection, keys)
		if err != nil {
			return nil, fmt.Errorf("error reading delete records from %s: %w", d.deleteRecordTableName, err)
		}
		for _, item := range items {
			objectInfo := S3ObjectInfo{}
			if err := attributevalue.UnmarshalMap(item, &objectInfo); err != nil {
				return nil, fmt.Errorf("error unmarshalling %v: %w", item, err)
			}
			deleteMarkerVersions[objectInfo.NodeId] = &objectInfo
		}

	}
	return deleteMarkerVersions, nil
}

func (d *dynamodbStore) getBatchItemsSingleTable(ctx context.Context, tableName string, projectionExpression *string, keys []map[string]types.AttributeValue) ([]map[string]types.AttributeValue, error) {
	var items []map[string]types.AttributeValue
	makeOneRequest := func(ctx context.Context, input *dynamodb.BatchGetItemInput) (unprocessedKeys types.KeysAndAttributes, err error) {
		var output *dynamodb.BatchGetItemOutput
		output, err = d.Client.BatchGetItem(ctx, input)
		if err != nil {
			return
		}
		responses, ok := output.Responses[tableName]
		if !ok {
			err = fmt.Errorf("unexpected error: no responses for table %s", tableName)
			return
		}
		items = append(items, responses...)
		unprocessedKeys = output.UnprocessedKeys[tableName]
		return
	}

	requestKeys := types.KeysAndAttributes{Keys: keys, ProjectionExpression: projectionExpression}
	input := dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{tableName: requestKeys}}
	unprocessed, err := makeOneRequest(ctx, &input)
	if err != nil {
		return nil, err
	}
	retryCount := 1
	for len(unprocessed.Keys) > 0 {
		waitDuration := time.Duration(retryCount)*time.Second + (time.Duration(rand.Intn(1000)) * time.Millisecond)
		time.Sleep(waitDuration)
		// Use the injected (request-scoped) logger, not the logrus global: these
		// retry warnings are useless without the request correlation the rest of
		// this store's log lines carry.
		d.LogInfoWithFields(logging.Fields{
			logging.KeyUnprocessedCount: len(unprocessed.Keys),
			logging.KeyOriginalCount:    len(keys),
			logging.KeyWaitDuration:     waitDuration.String(),
			logging.KeyRetryCount:       retryCount,
			logging.KeyTableName:        tableName,
		}, "retrying unprocessed DynamoDB batch-get items")
		input := dynamodb.BatchGetItemInput{RequestItems: map[string]types.KeysAndAttributes{tableName: unprocessed}}
		unprocessed, err = makeOneRequest(ctx, &input)
		if err != nil {
			return nil, err
		}
		retryCount++
	}
	return items, nil
}

func (d *dynamodbStore) RemoveDeleteRecords(ctx context.Context, restoringNodeIds []string) error {
	for i := 0; i < len(restoringNodeIds); i += maxWriteItemBatch {
		j := min(i+maxWriteItemBatch, len(restoringNodeIds))
		batch := restoringNodeIds[i:j]
		keys := make([]types.WriteRequest, len(batch))
		for i, nodeId := range batch {
			deleteRequest := types.DeleteRequest{Key: map[string]types.AttributeValue{"NodeId": &types.AttributeValueMemberS{Value: nodeId}}}
			keys[i] = types.WriteRequest{DeleteRequest: &deleteRequest}
		}
		err := d.deleteBatchItemsSingleTable(ctx, d.deleteRecordTableName, keys)
		if err != nil {
			return fmt.Errorf("error removing delete records from %s: %w", d.deleteRecordTableName, err)
		}
	}
	return nil
}

func (d *dynamodbStore) deleteBatchItemsSingleTable(ctx context.Context, tableName string, writeRequests []types.WriteRequest) error {
	makeOneRequest := func(ctx context.Context, input *dynamodb.BatchWriteItemInput) (unprocessedKeys []types.WriteRequest, err error) {
		var output *dynamodb.BatchWriteItemOutput
		output, err = d.Client.BatchWriteItem(ctx, input)
		if err != nil {
			return
		}
		unprocessedKeys = output.UnprocessedItems[tableName]
		return
	}

	input := dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{tableName: writeRequests}}
	unprocessed, err := makeOneRequest(ctx, &input)
	if err != nil {
		return err
	}
	retryCount := 1
	for unprocessed != nil && len(unprocessed) > 0 {
		waitDuration := time.Duration(retryCount)*time.Second + (time.Duration(rand.Intn(1000)) * time.Millisecond)
		time.Sleep(waitDuration)
		// See getBatchItemsSingleTable: injected logger, not the logrus global.
		d.LogInfoWithFields(logging.Fields{
			logging.KeyUnprocessedCount: len(unprocessed),
			logging.KeyOriginalCount:    len(writeRequests),
			logging.KeyWaitDuration:     waitDuration.String(),
			logging.KeyRetryCount:       retryCount,
			logging.KeyTableName:        tableName,
		}, "retrying unprocessed DynamoDB batch-write items")
		input := dynamodb.BatchWriteItemInput{RequestItems: map[string][]types.WriteRequest{tableName: unprocessed}}
		unprocessed, err = makeOneRequest(ctx, &input)
		if err != nil {
			return err
		}
		retryCount++
	}
	return nil
}
