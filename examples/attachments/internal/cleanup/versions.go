package cleanup

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/jackc/pgx/v5"

	"example.com/backend/examples/attachments/internal/objectkey"
	"example.com/backend/internal/platform/s3store"
)

type markers struct {
	key, version *string
}

type scanStep struct {
	next markers
	more bool
}

func (w *Reconciler) page(ctx context.Context, pos markers, report *Report) (scanStep, error) {
	page, err := w.store.Client().ListObjectVersions(ctx, &s3.ListObjectVersionsInput{
		Bucket: &w.bucket, Prefix: aws.String(objectkey.Prefix), MaxKeys: aws.Int32(1), KeyMarker: pos.key, VersionIdMarker: pos.version,
	})
	if err != nil || page.IsTruncated == nil || len(page.Versions)+len(page.DeleteMarkers) > 1 {
		return scanStep{}, errList
	}
	if len(page.DeleteMarkers) > 0 {
		report.Discrepancies++
		marker := page.DeleteMarkers[0]
		return following(page, aws.ToString(marker.Key), aws.ToString(marker.VersionId))
	}
	if len(page.Versions) == 0 {
		if *page.IsTruncated {
			return scanStep{}, errList
		}
		return scanStep{}, nil
	}
	v := page.Versions[0]
	key, id := aws.ToString(v.Key), aws.ToString(v.VersionId)
	step, err := following(page, key, id)
	if err != nil {
		return scanStep{}, err
	}
	if key == aws.ToString(pos.key) && id == aws.ToString(pos.version) {
		return scanStep{}, errList
	}
	if !strings.HasPrefix(key, objectkey.Prefix) || !s3store.ValidVersionID(id) {
		report.Discrepancies++
		return step, nil
	}
	decision, err := w.classifyVersion(ctx, key, id)
	if err != nil {
		return step, err
	}
	switch decision {
	case keep:
	case discrepancy:
		report.Discrepancies++
	case deletionCandidate:
		report.Candidates = append(report.Candidates, CandidateVersion{Key: key, VersionID: id})
		if !w.deleting {
			return step, nil
		}
		_, err := w.store.Client().DeleteObject(ctx, &s3.DeleteObjectInput{
			Bucket: &w.bucket, Key: v.Key, VersionId: v.VersionId,
		})
		if err != nil {
			return scanStep{}, errDelete
		}
		report.Deleted++
		return scanStep{next: pos, more: true}, nil
	}
	return step, nil
}

func following(page *s3.ListObjectVersionsOutput, key, id string) (scanStep, error) {
	if !*page.IsTruncated {
		return scanStep{}, nil
	}
	if key == "" || id == "" || aws.ToString(page.NextKeyMarker) != key || aws.ToString(page.NextVersionIdMarker) != id {
		return scanStep{}, errList
	}
	return scanStep{next: markers{key: page.NextKeyMarker, version: page.NextVersionIdMarker}, more: true}, nil
}

type versionDecision int

const (
	keep versionDecision = iota
	discrepancy
	deletionCandidate
)

func (w *Reconciler) classifyVersion(ctx context.Context, key, listedVersionID string) (versionDecision, error) {
	var state, confirmedVersionID string
	err := w.pool.QueryRow(ctx, `SELECT state,COALESCE(version_id,'')
        FROM app.attachment_upload WHERE object_key=$1`, key).Scan(&state, &confirmedVersionID)
	if errors.Is(err, pgx.ErrNoRows) {
		return discrepancy, nil
	}
	if err != nil {
		return keep, errDB
	}
	switch state {
	case "open", "verified":
		return keep, nil
	case "expired":
		return deletionCandidate, nil
	case "confirmed":
		if listedVersionID == confirmedVersionID {
			return keep, nil
		}
		if !s3store.ValidVersionID(confirmedVersionID) {
			return discrepancy, nil
		}
		present, err := w.acceptedVersionPresent(ctx, key, confirmedVersionID)
		if err != nil {
			return keep, err
		}
		if present {
			return deletionCandidate, nil
		}
	}
	return discrepancy, nil
}

func (w *Reconciler) acceptedVersionPresent(ctx context.Context, key, confirmedVersionID string) (bool, error) {
	head, err := w.store.Client().HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: &w.bucket, Key: &key, VersionId: &confirmedVersionID,
	})
	if err != nil {
		if status, ok := errors.AsType[*smithyhttp.ResponseError](err); ok && status.HTTPStatusCode() == http.StatusNotFound {
			return false, nil
		}
		return false, errHead
	}
	return aws.ToString(head.VersionId) == confirmedVersionID, nil
}
