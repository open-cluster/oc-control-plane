package s3

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"
)

type Store struct {
	client *s3.Client
	bucket string
}

func New(endpoint, region, bucket, accessKey, secretKey string) (*Store, error) {
	if bucket == "" || region == "" || accessKey == "" || secretKey == "" {
		return nil, errors.New("S3 bucket, region and credentials are required")
	}
	options := s3.Options{
		Region:      region,
		Credentials: credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
		HTTPClient:  &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}
	if endpoint != "" {
		u, err := url.Parse(endpoint)
		if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.ForceQuery {
			return nil, errors.New("invalid S3 endpoint")
		}
		host := u.Hostname()
		local := host == "127.0.0.1" || host == "::1" || host == "localhost"
		if u.Scheme != "https" && (!local || u.Scheme != "http") {
			return nil, errors.New("S3 endpoint requires HTTPS or local loopback")
		}
		options.BaseEndpoint = aws.String(endpoint)
		options.UsePathStyle = true
	}
	return &Store{client: s3.New(options), bucket: bucket}, nil
}

func key(org, id uuid.UUID) *string {
	return aws.String(org.String() + "/" + id.String())
}

func (s *Store) Put(ctx context.Context, org, id uuid.UUID, data []byte) error {
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &s.bucket,
		Key:    key(org, id),
		Body:   bytes.NewReader(data),
	})
	return err
}

func (s *Store) Get(ctx context.Context, org, id uuid.UUID, size int64) ([]byte, error) {
	result, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: &s.bucket,
		Key:    key(org, id),
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = result.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(result.Body, size+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != size {
		return nil, errors.New("attachment size differs from stored metadata")
	}
	return data, nil
}

func (s *Store) Delete(ctx context.Context, org, id uuid.UUID) error {
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: &s.bucket,
		Key:    key(org, id),
	})
	return err
}
