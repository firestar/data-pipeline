package blobstore

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// S3Config holds the connection params for any S3-compatible backend.
type S3Config struct {
	Endpoint  string // e.g. minio:9000
	Region    string // e.g. us-east-1
	AccessKey string
	SecretKey string
	Bucket    string
	UseSSL    bool
}

// S3 is a blobstore backed by any S3-compatible service: AWS S3, MinIO,
// SeaweedFS, etc.
type S3 struct {
	cli    *minio.Client
	bucket string
}

// NewS3 creates a client and ensures the bucket exists.
func NewS3(ctx context.Context, cfg S3Config) (*S3, error) {
	if cfg.Endpoint == "" || cfg.Bucket == "" {
		return nil, errors.New("s3 blobstore: endpoint and bucket are required")
	}
	cli, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: cfg.UseSSL,
		Region: cfg.Region,
	})
	if err != nil {
		return nil, fmt.Errorf("s3 client: %w", err)
	}
	exists, err := cli.BucketExists(ctx, cfg.Bucket)
	if err != nil {
		return nil, fmt.Errorf("bucket exists check: %w", err)
	}
	if !exists {
		region := cfg.Region
		if region == "" {
			region = "us-east-1"
		}
		if err := cli.MakeBucket(ctx, cfg.Bucket, minio.MakeBucketOptions{Region: region}); err != nil {
			// Tolerate races: another agent may have just created it.
			exists2, errExist := cli.BucketExists(ctx, cfg.Bucket)
			if errExist != nil || !exists2 {
				return nil, fmt.Errorf("create bucket: %w", err)
			}
		}
	}
	return &S3{cli: cli, bucket: cfg.Bucket}, nil
}

// PutIfAbsent uploads bytes from r under hash, skipping if already present.
func (s *S3) PutIfAbsent(ctx context.Context, hash string, size int64, r io.Reader) (bool, error) {
	key := Key(hash)
	if _, err := s.cli.StatObject(ctx, s.bucket, key, minio.StatObjectOptions{}); err == nil {
		// Already there — drain so producer side stays consistent.
		_, _ = io.Copy(io.Discard, r)
		return true, nil
	} else if !isNotFound(err) {
		return false, fmt.Errorf("stat existing blob: %w", err)
	}

	_, err := s.cli.PutObject(ctx, s.bucket, key, r, size, minio.PutObjectOptions{
		ContentType: "application/octet-stream",
	})
	if err != nil {
		return false, fmt.Errorf("put blob: %w", err)
	}
	return false, nil
}

// Get returns a streaming reader for the requested hash.
func (s *S3) Get(ctx context.Context, hash string) (io.ReadCloser, int64, error) {
	key := Key(hash)
	obj, err := s.cli.GetObject(ctx, s.bucket, key, minio.GetObjectOptions{})
	if err != nil {
		return nil, 0, fmt.Errorf("get blob: %w", err)
	}
	st, err := obj.Stat()
	if err != nil {
		_ = obj.Close()
		if isNotFound(err) {
			return nil, 0, ErrNotFound
		}
		return nil, 0, fmt.Errorf("stat blob: %w", err)
	}
	return obj, st.Size, nil
}

// Head returns the blob size.
func (s *S3) Head(ctx context.Context, hash string) (int64, error) {
	key := Key(hash)
	st, err := s.cli.StatObject(ctx, s.bucket, key, minio.StatObjectOptions{})
	if err != nil {
		if isNotFound(err) {
			return 0, ErrNotFound
		}
		return 0, fmt.Errorf("head blob: %w", err)
	}
	return st.Size, nil
}

// Close is a no-op for the MinIO client.
func (s *S3) Close() error { return nil }

func isNotFound(err error) bool {
	if err == nil {
		return false
	}
	resp := minio.ToErrorResponse(err)
	return resp.Code == "NoSuchKey" || resp.Code == "NotFound" || resp.StatusCode == 404
}
