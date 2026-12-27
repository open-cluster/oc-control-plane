package s3

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"

	"github.com/open-cluster/oc-control-plane/internal/attachment"
)

type Store struct {
	client   *s3.Client
	bucket   string
	location string
}

func New(ctx context.Context, bucket, endpoint string) (*Store, error) {
	if bucket == "" {
		return nil, errors.New("OC_S3_BUCKET is required for S3")
	}
	endpoint = strings.TrimRight(endpoint, "/")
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
	}
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil || cfg.Region == "" {
		return nil, errors.New("S3 requires valid AWS configuration and region")
	}
	client := s3.NewFromConfig(cfg, func(options *s3.Options) {
		options.HTTPClient = &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
		options.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
		// Only the endpoint recorded with the attachment can select its store.
		options.BaseEndpoint = nil
		if endpoint != "" {
			options.BaseEndpoint = aws.String(endpoint)
			options.UsePathStyle = true
		}
	})
	return &Store{client: client, bucket: bucket, location: endpoint + "/" + bucket}, nil
}

func (s *Store) Location() string { return s.location }

func objectKey(org, id uuid.UUID) *string {
	return aws.String(org.String() + "/" + id.String())
}

func (s *Store) Put(ctx context.Context, org, id uuid.UUID, data []byte) error {
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &s.bucket,
		Key:    objectKey(org, id),
		Body:   bytes.NewReader(data),
	})
	return err
}

func (s *Store) Get(ctx context.Context, org, id uuid.UUID, size int64, executionRead bool) ([]byte, error) {
	result, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: &s.bucket,
		Key:    objectKey(org, id),
	}, func(options *s3.Options) {
		// The durable execution owns the retry schedule for input reads.
		if executionRead {
			options.RetryMaxAttempts = 1
		}
	})
	if err != nil {
		var response interface{ HTTPStatusCode() int }
		if errors.As(err, &response) {
			status := response.HTTPStatusCode()
			if status >= 400 && status < 500 && status != http.StatusRequestTimeout && status != http.StatusTooManyRequests {
				return nil, attachment.ErrUnavailable
			}
		}
		return nil, err
	}
	defer func() { _ = result.Body.Close() }()
	data, err := io.ReadAll(io.LimitReader(result.Body, size+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) != size {
		return nil, attachment.ErrUnavailable
	}
	return data, nil
}

func (s *Store) Delete(ctx context.Context, org, id uuid.UUID) error {
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: &s.bucket,
		Key:    objectKey(org, id),
	})
	return err
}
