package store

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The delete record shape process-jobs-service writes for a multi-file
// package (internal/packagedelete saveDeleteRecord).
func multiFileRecord() map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"NodeId":          &types.AttributeValueMemberS{Value: "N:package:1"},
		"S3Bucket":        &types.AttributeValueMemberS{Value: "b"},
		"S3Key":           &types.AttributeValueMemberS{Value: "k0"},
		"S3ObjectVersion": &types.AttributeValueMemberS{Value: "v0"},
		"ObjectSize":      &types.AttributeValueMemberS{Value: "30"},
		"PackageFiles": &types.AttributeValueMemberL{Value: []types.AttributeValue{
			&types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
				"S3Bucket":        &types.AttributeValueMemberS{Value: "b"},
				"S3Key":           &types.AttributeValueMemberS{Value: "k1"},
				"S3ObjectVersion": &types.AttributeValueMemberS{Value: "v1"},
			}},
			&types.AttributeValueMemberM{Value: map[string]types.AttributeValue{
				"S3Bucket":        &types.AttributeValueMemberS{Value: "b2"},
				"S3Key":           &types.AttributeValueMemberS{Value: "k2"},
				"S3ObjectVersion": &types.AttributeValueMemberS{Value: "v2"},
			}},
		}},
	}
}

func TestS3ObjectInfoAllObjects(t *testing.T) {
	var info S3ObjectInfo
	require.NoError(t, attributevalue.UnmarshalMap(multiFileRecord(), &info))

	all := info.AllObjects()
	require.Len(t, all, 3)
	assert.Equal(t, S3ObjectInfo{NodeId: "N:package:1", Bucket: "b", Key: "k0", VersionId: "v0", Size: "30"}, all[0])
	assert.Equal(t, S3ObjectInfo{NodeId: "N:package:1", Bucket: "b", Key: "k1", VersionId: "v1"}, all[1])
	assert.Equal(t, S3ObjectInfo{NodeId: "N:package:1", Bucket: "b2", Key: "k2", VersionId: "v2"}, all[2])
	assert.Empty(t, info.MissingVersions())

	size, err := info.GetSize()
	require.NoError(t, err)
	assert.Equal(t, int64(30), size, "ObjectSize is the whole package")
}

func TestS3ObjectInfoSingleFileAndMissingVersions(t *testing.T) {
	single := S3ObjectInfo{NodeId: "N:package:2", Bucket: "b", Key: "k", VersionId: "v"}
	assert.Equal(t, []S3ObjectInfo{single}, single.AllObjects())

	info := S3ObjectInfo{NodeId: "N:package:3", Bucket: "b", Key: "k0", VersionId: "v0",
		PackageFiles: []PackageFile{{Bucket: "b", Key: "k1"}}}
	missing := info.MissingVersions()
	require.Len(t, missing, 1)
	assert.Equal(t, "k1", missing[0].Key)
}
