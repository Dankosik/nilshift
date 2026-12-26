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

	"example.com/backend/internal/platform/s3store"
	"example.com/backend/internal/platform/service/strict"
)

type cursor struct {
	revision     int64
	key, version *string
	repeat       bool
}

const prefix = "attachments/"

func (w *Reconciler) page(ctx context.Context, pos cursor, report *Report) (cursor, error) {
	page, err := w.store.Client().ListObjectVersions(ctx, &s3.ListObjectVersionsInput{
		Bucket: &w.bucket, Prefix: aws.String(prefix), MaxKeys: aws.Int32(1), KeyMarker: pos.key, VersionIdMarker: pos.version,
	})
	if err != nil || page.IsTruncated == nil || len(page.Versions)+len(page.DeleteMarkers) > 1 {
		return cursor{}, errList
	}
	if len(page.DeleteMarkers) > 0 {
		report.Discrepancies++
		return following(page, page.DeleteMarkers[0].Key, page.DeleteMarkers[0].VersionId)
	}
	if len(page.Versions) == 0 {
		if *page.IsTruncated {
			return cursor{}, errList
		}
		return cursor{}, nil
	}
	v := page.Versions[0]
	next, err := following(page, v.Key, v.VersionId)
	if err != nil {
		return cursor{}, err
	}
	key, id := aws.ToString(v.Key), aws.ToString(v.VersionId)
	if key == aws.ToString(pos.key) && id == aws.ToString(pos.version) {
		return cursor{}, errList
	}
	if !strings.HasPrefix(key, prefix) || !strict.CleanBounded(id, 1024) || id == "null" {
		report.Discrepancies++
		return next, nil
	}
	remove, err := w.candidate(ctx, key, id, report)
	if err != nil || !remove {
		return next, err
	}
	report.Candidates = append(report.Candidates, s3store.ObjectVersion{Key: key, VersionID: id})
	if !w.deleting {
		return next, nil
	}
	_, err = w.store.Client().DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: &w.bucket, Key: v.Key, VersionId: v.VersionId,
	})
	if err != nil {
		return cursor{}, errDelete
	}
	report.Deleted++
	pos.repeat = true
	return pos, nil
}

func following(page *s3.ListObjectVersionsOutput, key, id *string) (cursor, error) {
	if !*page.IsTruncated {
		return cursor{}, nil
	}
	if aws.ToString(key) == "" || aws.ToString(id) == "" ||
		aws.ToString(page.NextKeyMarker) != *key || aws.ToString(page.NextVersionIdMarker) != *id {
		return cursor{}, errList
	}
	return cursor{key: page.NextKeyMarker, version: page.NextVersionIdMarker}, nil
}

func (w *Reconciler) candidate(ctx context.Context, key, id string, report *Report) (bool, error) {
	var state, accepted string
	err := w.pool.QueryRow(ctx, `SELECT state,COALESCE(version_id,'')
        FROM app.attachment_upload WHERE object_key=$1`, key).Scan(&state, &accepted)
	if errors.Is(err, pgx.ErrNoRows) {
		report.Discrepancies++
		return false, nil
	}
	if err != nil {
		return false, errDB
	}
	switch state {
	case "open", "verified":
		return false, nil
	case "expired":
		return true, nil
	case "confirmed":
		if id == accepted {
			return false, nil
		}
		if !strict.CleanBounded(accepted, 1024) || accepted == "null" {
			report.Discrepancies++
			return false, nil
		}
		head, err := w.store.Client().HeadObject(ctx, &s3.HeadObjectInput{
			Bucket: &w.bucket, Key: &key, VersionId: &accepted,
		})
		if err != nil {
			if status, ok := errors.AsType[*smithyhttp.ResponseError](err); !ok || status.HTTPStatusCode() != http.StatusNotFound {
				return false, errHead
			}
		} else if aws.ToString(head.VersionId) == accepted {
			return true, nil
		}
	}
	report.Discrepancies++
	return false, nil
}
