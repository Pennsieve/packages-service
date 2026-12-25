package regions

import "strings"

// ForBucket is the AWS region of a Pennsieve storage bucket, which its name's
// suffix gives (-use1, -afs1); us-east-1 for a name without one.
func ForBucket(bucketName string) string {
	return ForBucketOr(bucketName, "us-east-1")
}

// ForBucketOr is ForBucket with the region to use for a name without a
// region suffix.
func ForBucketOr(bucketName, fallback string) string {
	switch {
	case strings.HasSuffix(bucketName, "-use1"):
		return "us-east-1"
	case strings.HasSuffix(bucketName, "-afs1"):
		return "af-south-1"
	}
	return fallback
}
