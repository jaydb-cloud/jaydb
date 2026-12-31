package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"runtime/trace"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"

	"github.com/avivklas/jaydb/pkg/storage"
)

// ErrObjectTooLarge is returned when an S3 object exceeds Config.MaxObjectSize.
var ErrObjectTooLarge = errors.New("s3 storage: object exceeds maximum allowed size")

// defaultMaxObjectSize caps S3 GetObject body reads when Config.MaxObjectSize is unset.
const defaultMaxObjectSize int64 = 100 << 20 // 100 MiB

// Config defines connection details for an S3 / S3-compatible bucket endpoint.
type Config struct {
	Endpoint              string // e.g. "https://s3.amazonaws.com" or "http://localhost:9000"
	Bucket                string
	Region                string
	AccessKey             string
	SecretKey             string
	SessionToken          string
	Prefix                string
	HTTPClient            *http.Client
	ExpectedBucketOwner   string // Optional AWS account ID expected to own Bucket
	MaxObjectSize         int64  // Optional cap on GetObject body size (defaults to 100 MiB)
	AllowDummyCredentials bool   // Inject static dummy credentials when Endpoint is set without keys (local emulators only)
}

// ErrInvalidKey is returned when a storage key contains forbidden path segments or control characters.
var ErrInvalidKey = errors.New("s3 storage: invalid key")

// Driver implements storage.Driver using official AWS SDK v2 for S3 with SigV4 and IAM role support.
type Driver struct {
	cfg                 Config
	client              *s3.Client
	bucket              string
	prefix              string
	expectedBucketOwner *string
	maxObjectSize       int64
}

// NewDriver initializes a new AWS SDK v2 S3 storage driver.
func NewDriver(cfg Config) (storage.Driver, error) {
	ctx := context.Background()
	region := cfg.Region
	if region == "" {
		region = os.Getenv("JAYDB_S3_REGION")
	}
	if region == "" {
		region = os.Getenv("AWS_REGION")
	}
	if region == "" {
		region = "us-east-1"
	}

	var opts []func(*config.LoadOptions) error
	opts = append(opts, config.WithRegion(region))

	if cfg.HTTPClient != nil {
		opts = append(opts, config.WithHTTPClient(cfg.HTTPClient))
	}

	sessionToken := cfg.SessionToken
	if sessionToken == "" {
		sessionToken = os.Getenv("AWS_SESSION_TOKEN")
	}

	if cfg.AccessKey != "" && cfg.SecretKey != "" {
		opts = append(opts, config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(cfg.AccessKey, cfg.SecretKey, sessionToken)))
	} else if cfg.AllowDummyCredentials && cfg.Endpoint != "" {
		opts = append(opts, config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("dummy-key", "dummy-secret", "")))
	}

	awsCfg, err := config.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to load AWS config: %w", err)
	}

	s3Client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(cfg.Endpoint)
			o.UsePathStyle = true
		}
	})

	prefix := strings.Trim(cfg.Prefix, "/")
	var expectedOwner *string
	if owner := strings.TrimSpace(cfg.ExpectedBucketOwner); owner != "" {
		expectedOwner = aws.String(owner)
	}
	maxObjSize := cfg.MaxObjectSize
	if maxObjSize <= 0 {
		maxObjSize = defaultMaxObjectSize
	}

	return &Driver{
		cfg:                 cfg,
		client:              s3Client,
		bucket:              cfg.Bucket,
		prefix:              prefix,
		expectedBucketOwner: expectedOwner,
		maxObjectSize:       maxObjSize,
	}, nil
}

func validateS3Key(key string, allowEmpty bool) error {
	if key == "" {
		if allowEmpty {
			return nil
		}
		return ErrInvalidKey
	}
	if strings.ContainsAny(key, "\x00\\") {
		return ErrInvalidKey
	}
	for _, r := range key {
		if r < 0x20 || r == 0x7f {
			return ErrInvalidKey
		}
	}
	clean := strings.TrimPrefix(key, "/")
	for _, seg := range strings.Split(clean, "/") {
		if seg == "." || seg == ".." {
			return ErrInvalidKey
		}
	}
	return nil
}

func (d *Driver) resolveKey(key string) (string, error) {
	if err := validateS3Key(key, true); err != nil {
		return "", err
	}
	cleanKey := strings.TrimPrefix(key, "/")
	if d.prefix == "" {
		return cleanKey, nil
	}
	return d.prefix + "/" + cleanKey, nil
}

func (d *Driver) Get(ctx context.Context, key string) (*storage.Object, error) {
	defer trace.StartRegion(ctx, "s3.get").End()
	if err := validateS3Key(key, false); err != nil {
		return nil, err
	}
	s3Key, err := d.resolveKey(key)
	if err != nil {
		return nil, err
	}
	out, err := d.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket:              aws.String(d.bucket),
		Key:                 aws.String(s3Key),
		ExpectedBucketOwner: d.expectedBucketOwner,
	})
	if err != nil {
		var noKey *types.NoSuchKey
		var notFound *types.NotFound
		if errors.As(err, &noKey) || errors.As(err, &notFound) {
			return nil, storage.ErrNotFound
		}
		var apiErr smithy.APIError
		if errors.As(err, &apiErr) && (apiErr.ErrorCode() == "NoSuchKey" || apiErr.ErrorCode() == "NotFound" || apiErr.ErrorCode() == "404") {
			return nil, storage.ErrNotFound
		}
		return nil, fmt.Errorf("s3 get failed: %w", err)
	}
	defer func() {
		if closeErr := out.Body.Close(); closeErr != nil {
			slog.WarnContext(ctx, "jaydb s3: failed to close response body",
				"component", "storage.s3",
				"op", "close_body",
				"error", closeErr)
		}
	}()

	bodyRegion := trace.StartRegion(ctx, "s3.read_body")
	data, err := io.ReadAll(io.LimitReader(out.Body, d.maxObjectSize+1))
	bodyRegion.End()
	if err != nil {
		return nil, fmt.Errorf("s3 read body failed: %w", err)
	}
	if int64(len(data)) > d.maxObjectSize {
		return nil, fmt.Errorf("%w: key %q exceeds %d bytes", ErrObjectTooLarge, key, d.maxObjectSize)
	}

	etag := ""
	if out.ETag != nil {
		etag = strings.Trim(*out.ETag, `"`)
		etag = fmt.Sprintf(`"%s"`, etag)
	}

	modTime := time.Now()
	if out.LastModified != nil {
		modTime = *out.LastModified
	}

	return &storage.Object{
		Key:     key,
		Value:   data,
		ETag:    etag,
		ModTime: modTime,
	}, nil
}

func (d *Driver) Put(ctx context.Context, key string, value []byte, expectedETag string) (*storage.Object, error) {
	defer trace.StartRegion(ctx, "s3.put").End()
	if err := validateS3Key(key, false); err != nil {
		return nil, err
	}
	s3Key, err := d.resolveKey(key)
	if err != nil {
		return nil, err
	}
	input := &s3.PutObjectInput{
		Bucket:              aws.String(d.bucket),
		Key:                 aws.String(s3Key),
		Body:                bytes.NewReader(value),
		ExpectedBucketOwner: d.expectedBucketOwner,
	}

	if expectedETag == storage.MatchAnyETag {
		input.IfNoneMatch = aws.String("*")
	} else if expectedETag != "" {
		cleanETag := strings.Trim(expectedETag, `"`)
		input.IfMatch = aws.String(fmt.Sprintf(`"%s"`, cleanETag))
	}

	out, err := d.client.PutObject(ctx, input)
	if err != nil {
		var apiErr smithy.APIError
		if errors.As(err, &apiErr) {
			switch apiErr.ErrorCode() {
			case "PreconditionFailed", "412":
				if expectedETag == storage.MatchAnyETag {
					return nil, storage.ErrAlreadyExists
				}
				return nil, storage.ErrVersionMismatch

			case "AccessDenied":
				// Only If-None-Match may treat a 403 as "it already exists".
				// S3 can answer AccessDenied rather than 412 there so that a
				// caller without read access cannot use the precondition as an
				// existence oracle, and for create-only the two outcomes are
				// operationally the same: this caller did not create the object.
				if expectedETag == storage.MatchAnyETag {
					return nil, storage.ErrAlreadyExists
				}

				// For If-Match it is NOT the same, and conflating them hides a
				// misconfiguration behind a plausible-looking conflict. A
				// conditional overwrite requires BOTH s3:PutObject and
				// s3:GetObject; missing the latter denies every attempt. Reported
				// as ErrVersionMismatch that reaches the client as 412, so a
				// permanent permissions failure is indistinguishable from a
				// concurrent writer -- the caller re-reads, gets a validator that
				// was never wrong, sends it back, and is denied again forever.
				return nil, fmt.Errorf(
					"s3 conditional put denied for %q: If-Match requires both s3:PutObject "+
						"and s3:GetObject on this bucket: %w", s3Key, err)
			}
		}

		return nil, fmt.Errorf("s3 put failed: %w", err)
	}

	etag := ""
	if out.ETag != nil {
		etag = strings.Trim(*out.ETag, `"`)
		etag = fmt.Sprintf(`"%s"`, etag)
	}

	return &storage.Object{
		Key:     key,
		Value:   value,
		ETag:    etag,
		ModTime: time.Now(),
	}, nil
}

func (d *Driver) Delete(ctx context.Context, key string, expectedETag string) error {
	defer trace.StartRegion(ctx, "s3.delete").End()
	if err := validateS3Key(key, false); err != nil {
		return err
	}
	s3Key, err := d.resolveKey(key)
	if err != nil {
		return err
	}
	input := &s3.DeleteObjectInput{
		Bucket:              aws.String(d.bucket),
		Key:                 aws.String(s3Key),
		ExpectedBucketOwner: d.expectedBucketOwner,
	}
	if expectedETag != "" && expectedETag != storage.MatchAnyETag {
		cleanETag := strings.Trim(expectedETag, `"`)
		input.IfMatch = aws.String(fmt.Sprintf(`"%s"`, cleanETag))
	}
	_, err = d.client.DeleteObject(ctx, input)
	if err != nil {
		var noKey *types.NoSuchKey
		var notFound *types.NotFound
		if errors.As(err, &noKey) || errors.As(err, &notFound) {
			return storage.ErrNotFound
		}
		var apiErr smithy.APIError
		if errors.As(err, &apiErr) {
			switch apiErr.ErrorCode() {
			case "PreconditionFailed", "412":
				return storage.ErrVersionMismatch
			case "NoSuchKey", "NotFound", "404":
				return storage.ErrNotFound
			case "AccessDenied":
				if expectedETag != "" && expectedETag != storage.MatchAnyETag {
					return fmt.Errorf(
						"s3 conditional delete denied for %q: If-Match requires both s3:DeleteObject "+
							"and s3:GetObject on this bucket: %w", s3Key, err)
				}
			}
		}
		return fmt.Errorf("s3 delete failed: %w", err)
	}
	return nil
}

func (d *Driver) List(ctx context.Context, prefix string, opts storage.ListOptions) ([]*storage.KeyMeta, string, error) {
	defer trace.StartRegion(ctx, "s3.list").End()
	s3Prefix, err := d.resolveKey(prefix)
	if err != nil {
		return nil, "", err
	}
	input := &s3.ListObjectsV2Input{
		Bucket:              aws.String(d.bucket),
		Prefix:              aws.String(s3Prefix),
		ExpectedBucketOwner: d.expectedBucketOwner,
	}
	if opts.Limit > 0 {
		input.MaxKeys = aws.Int32(int32(opts.Limit))
	}
	if opts.Cursor != "" {
		input.ContinuationToken = aws.String(opts.Cursor)
	}

	out, err := d.client.ListObjectsV2(ctx, input)
	if err != nil {
		return nil, "", fmt.Errorf("s3 list failed: %w", err)
	}

	var results []*storage.KeyMeta
	for _, obj := range out.Contents {
		if obj.Key == nil {
			continue
		}
		k := *obj.Key
		if d.prefix != "" {
			k = strings.TrimPrefix(k, d.prefix+"/")
		}
		etag := ""
		if obj.ETag != nil {
			etag = strings.Trim(*obj.ETag, `"`)
			etag = fmt.Sprintf(`"%s"`, etag)
		}
		modTime := time.Now()
		if obj.LastModified != nil {
			modTime = *obj.LastModified
		}

		var size int64
		if obj.Size != nil {
			size = *obj.Size
		}

		results = append(results, &storage.KeyMeta{
			Key:     k,
			Size:    size,
			ETag:    etag,
			ModTime: modTime,
		})
	}

	nextCursor := ""
	if out.NextContinuationToken != nil {
		nextCursor = *out.NextContinuationToken
	}

	return results, nextCursor, nil
}

func (d *Driver) Close() error {
	return nil
}
