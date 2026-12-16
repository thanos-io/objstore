// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package s3

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.uber.org/atomic"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/minio/minio-go/v7/pkg/encrypt"
	"github.com/pkg/errors"
	"github.com/prometheus/common/model"

	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/errutil"
	"github.com/thanos-io/objstore/exthttp"
)

const endpoint string = "localhost:80"

func TestParseConfig(t *testing.T) {
	input := []byte(`bucket: abcd
insecure: false`)
	cfg, err := parseConfig(input)
	testutil.Ok(t, err)

	if cfg.Bucket != "abcd" {
		t.Errorf("parsing of bucket failed: got %v, expected %v", cfg.Bucket, "abcd")
	}
	if cfg.Insecure {
		t.Errorf("parsing of insecure failed: got %v, expected %v", cfg.Insecure, false)
	}
}

func TestParseConfig_SSEConfig(t *testing.T) {
	input := []byte(`bucket: abdd
endpoint: "s3-endpoint"
sse_config:
  type: SSE-S3`)

	cfg, err := parseConfig(input)
	testutil.Ok(t, err)
	testutil.Ok(t, validate(cfg))

	input2 := []byte(`bucket: abdd
endpoint: "s3-endpoint"
sse_config:
  type: SSE-C`)

	cfg, err = parseConfig(input2)
	testutil.Ok(t, err)
	testutil.NotOk(t, validate(cfg))

	input3 := []byte(`bucket: abdd
endpoint: "s3-endpoint"
sse_config:
  type: SSE-C
  kms_key_id: qweasd`)

	cfg, err = parseConfig(input3)
	testutil.Ok(t, err)
	testutil.NotOk(t, validate(cfg))

	input4 := []byte(`bucket: abdd
endpoint: "s3-endpoint"
sse_config:
  type: SSE-C
  encryption_key: /some/file`)

	cfg, err = parseConfig(input4)
	testutil.Ok(t, err)
	testutil.Ok(t, validate(cfg))

	input5 := []byte(`bucket: abdd
endpoint: "s3-endpoint"
sse_config:
  type: SSE-KMS`)

	cfg, err = parseConfig(input5)
	testutil.Ok(t, err)
	testutil.NotOk(t, validate(cfg))

	input6 := []byte(`bucket: abdd
endpoint: "s3-endpoint"
sse_config:
  type: SSE-KMS
  kms_key_id: abcd1234-ab12-cd34-1234567890ab`)

	cfg, err = parseConfig(input6)
	testutil.Ok(t, err)
	testutil.Ok(t, validate(cfg))

	input7 := []byte(`bucket: abdd
endpoint: "s3-endpoint"
sse_config:
  type: SSE-KMS
  kms_key_id: abcd1234-ab12-cd34-1234567890ab
  kms_encryption_context:
    key: value
    something: else
    a: b`)

	cfg, err = parseConfig(input7)
	testutil.Ok(t, err)
	testutil.Ok(t, validate(cfg))

	input8 := []byte(`bucket: abdd
endpoint: "s3-endpoint"
sse_config:
  type: SSE-MagicKey
  kms_key_id: abcd1234-ab12-cd34-1234567890ab
  encryption_key: /some/file`)

	cfg, err = parseConfig(input8)
	testutil.Ok(t, err)
	// Since the error handling for "proper type" if done as we're setting up the bucket.
	testutil.Ok(t, validate(cfg))
}

func TestParseConfig_DefaultHTTPConfig(t *testing.T) {
	input := []byte(`bucket: abcd
insecure: false`)
	cfg, err := parseConfig(input)
	testutil.Ok(t, err)

	if time.Duration(cfg.HTTPConfig.IdleConnTimeout) != time.Duration(90*time.Second) {
		t.Errorf("parsing of idle_conn_timeout failed: got %v, expected %v",
			time.Duration(cfg.HTTPConfig.IdleConnTimeout), time.Duration(90*time.Second))
	}

	if time.Duration(cfg.HTTPConfig.ResponseHeaderTimeout) != time.Duration(2*time.Minute) {
		t.Errorf("parsing of response_header_timeout failed: got %v, expected %v",
			time.Duration(cfg.HTTPConfig.IdleConnTimeout), time.Duration(2*time.Minute))
	}

	if cfg.HTTPConfig.InsecureSkipVerify {
		t.Errorf("parsing of insecure_skip_verify failed: got %v, expected %v", cfg.HTTPConfig.InsecureSkipVerify, false)
	}

	if cfg.HTTPConfig.ForceAttemptHTTP2 {
		t.Errorf("parsing of force_attempt_http2 failed: got %v, expected %v", cfg.HTTPConfig.ForceAttemptHTTP2, false)
	}
}

func TestParseConfig_CustomHTTPConfig(t *testing.T) {
	input := []byte(`bucket: abcd
insecure: false
http_config:
  insecure_skip_verify: true
  idle_conn_timeout: 50s
  response_header_timeout: 1m
  force_attempt_http2: true`)
	cfg, err := parseConfig(input)
	testutil.Ok(t, err)

	if time.Duration(cfg.HTTPConfig.IdleConnTimeout) != time.Duration(50*time.Second) {
		t.Errorf("parsing of idle_conn_timeout failed: got %v, expected %v",
			time.Duration(cfg.HTTPConfig.IdleConnTimeout), time.Duration(50*time.Second))
	}

	if time.Duration(cfg.HTTPConfig.ResponseHeaderTimeout) != time.Duration(1*time.Minute) {
		t.Errorf("parsing of response_header_timeout failed: got %v, expected %v",
			time.Duration(cfg.HTTPConfig.IdleConnTimeout), time.Duration(1*time.Minute))
	}

	if !cfg.HTTPConfig.InsecureSkipVerify {
		t.Errorf("parsing of insecure_skip_verify failed: got %v, expected %v", cfg.HTTPConfig.InsecureSkipVerify, false)
	}

	if !cfg.HTTPConfig.ForceAttemptHTTP2 {
		t.Errorf("parsing of force_attempt_http2 failed: got %v, expected %v", cfg.HTTPConfig.ForceAttemptHTTP2, true)
	}
}

func TestParseConfig_CustomHTTPConfigWithTLS(t *testing.T) {
	input := []byte(`bucket: abcd
insecure: false
http_config:
  tls_config:
    ca_file: /certs/ca.crt
    cert_file: /certs/cert.crt
    key_file: /certs/key.key
    server_name: server
    insecure_skip_verify: false
  `)
	cfg, err := parseConfig(input)
	testutil.Ok(t, err)

	testutil.Equals(t, "/certs/ca.crt", cfg.HTTPConfig.TLSConfig.CAFile)
	testutil.Equals(t, "/certs/cert.crt", cfg.HTTPConfig.TLSConfig.CertFile)
	testutil.Equals(t, "/certs/key.key", cfg.HTTPConfig.TLSConfig.KeyFile)
	testutil.Equals(t, "server", cfg.HTTPConfig.TLSConfig.ServerName)
	testutil.Equals(t, false, cfg.HTTPConfig.TLSConfig.InsecureSkipVerify)
}

func TestParseConfig_CustomLegacyInsecureSkipVerify(t *testing.T) {
	input := []byte(`bucket: abcd
insecure: false
http_config:
  insecure_skip_verify: true
  tls_config:
    insecure_skip_verify: false
  `)
	cfg, err := parseConfig(input)
	testutil.Ok(t, err)
	transport, err := exthttp.DefaultTransport(cfg.HTTPConfig)
	testutil.Ok(t, err)
	testutil.Equals(t, true, transport.TLSClientConfig.InsecureSkipVerify)
}

func TestValidate_OK(t *testing.T) {
	input := []byte(`bucket: "bucket-name"
endpoint: "s3-endpoint"
access_key: "access_key"
insecure: false
signature_version2: false
secret_key: "secret_key"
http_config:
  insecure_skip_verify: false
  idle_conn_timeout: 50s`)
	cfg, err := parseConfig(input)
	testutil.Ok(t, err)
	testutil.Ok(t, validate(cfg))
	testutil.Assert(t, cfg.PutUserMetadata != nil, "map should not be nil")

	input2 := []byte(`bucket: "bucket-name"
endpoint: "s3-endpoint"
access_key: "access_key"
insecure: false
signature_version2: false
secret_key: "secret_key"
put_user_metadata:
  "X-Amz-Acl": "bucket-owner-full-control"
http_config:
  idle_conn_timeout: 0s`)
	cfg2, err := parseConfig(input2)
	testutil.Ok(t, err)
	testutil.Ok(t, validate(cfg2))

	testutil.Equals(t, "bucket-owner-full-control", cfg2.PutUserMetadata["X-Amz-Acl"])

	input3 := []byte(`bucket: "bucket-name"
endpoint: "s3-endpoint"
access_key: "access_key"
insecure: false
signature_version2: false
secret_key: "secret_key"
session_token: "session_token"
http_config:
  idle_conn_timeout: 0s`)
	cfg3, err := parseConfig(input3)
	testutil.Ok(t, err)
	testutil.Ok(t, validate(cfg3))

	testutil.Equals(t, "session_token", cfg3.SessionToken)
}

func TestParseConfig_PartSize(t *testing.T) {
	input := []byte(`bucket: "bucket-name"
endpoint: "s3-endpoint"
access_key: "access_key"
insecure: false
signature_version2: false
secret_key: "secret_key"
http_config:
  insecure_skip_verify: false
  idle_conn_timeout: 50s`)

	cfg, err := parseConfig(input)
	testutil.Ok(t, err)
	testutil.Assert(t, cfg.PartSize == 1024*1024*64, "when part size not set it should default to 128MiB")

	input2 := []byte(`bucket: "bucket-name"
endpoint: "s3-endpoint"
access_key: "access_key"
insecure: false
signature_version2: false
secret_key: "secret_key"
part_size: 104857600
http_config:
  insecure_skip_verify: false
  idle_conn_timeout: 50s`)
	cfg2, err := parseConfig(input2)
	testutil.Ok(t, err)
	testutil.Assert(t, cfg2.PartSize == 1024*1024*100, "when part size should be set to 100MiB")
}

func TestParseConfig_OldSEEncryptionFieldShouldFail(t *testing.T) {
	input := []byte(`bucket: "bucket-name"
endpoint: "s3-endpoint"
access_key: "access_key"
insecure: false
signature_version2: false
encrypt_sse: false
secret_key: "secret_key"
see_encryption: true
put_user_metadata:
  "X-Amz-Acl": "bucket-owner-full-control"
http_config:
  idle_conn_timeout: 0s`)
	_, err := parseConfig(input)
	testutil.NotOk(t, err)
}

func TestParseConfig_ListObjectsV1(t *testing.T) {
	input := []byte(`bucket: "bucket-name"
endpoint: "s3-endpoint"`)

	cfg, err := parseConfig(input)
	testutil.Ok(t, err)

	if cfg.ListObjectsVersion != "" {
		t.Errorf("when list_objects_version not set, it should default to empty")
	}

	input2 := []byte(`bucket: "bucket-name"
endpoint: "s3-endpoint"
list_objects_version: "abcd"`)

	cfg2, err := parseConfig(input2)
	testutil.Ok(t, err)

	if cfg2.ListObjectsVersion != "abcd" {
		t.Errorf("parsing of list_objects_version failed: got %v, expected %v", cfg.ListObjectsVersion, "abcd")
	}
}

func TestBucket_getServerSideEncryption(t *testing.T) {
	// Default config should return no SSE config.
	cfg := DefaultConfig
	cfg.Endpoint = endpoint
	bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)

	sse, err := bkt.getServerSideEncryption(context.Background())
	testutil.Ok(t, err)
	testutil.Equals(t, nil, sse)

	// If SSE is configured in the client config it should be used.
	cfg = DefaultConfig
	cfg.Endpoint = endpoint
	cfg.SSEConfig = SSEConfig{Type: SSES3}
	bkt, err = NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)

	sse, err = bkt.getServerSideEncryption(context.Background())
	testutil.Ok(t, err)
	testutil.Equals(t, encrypt.S3, sse.Type())

	// SSE-KMS can be configured in the client config with an optional
	// KMSEncryptionContext - In this case the encryptionContextHeader should be
	// a base64 encoded string which represents a string-string map "{}"
	cfg = DefaultConfig
	cfg.Endpoint = endpoint
	cfg.SSEConfig = SSEConfig{
		Type:     SSEKMS,
		KMSKeyID: "key",
	}
	bkt, err = NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)

	sse, err = bkt.getServerSideEncryption(context.Background())
	testutil.Ok(t, err)
	testutil.Equals(t, encrypt.KMS, sse.Type())

	encryptionContextHeader := "X-Amz-Server-Side-Encryption-Context"
	headers := make(http.Header)
	sse.Marshal(headers)
	wantJson, err := json.Marshal(make(map[string]string))
	testutil.Ok(t, err)
	want := base64.StdEncoding.EncodeToString(wantJson)
	testutil.Equals(t, want, headers.Get(encryptionContextHeader))

	// If the KMSEncryptionContext is set then the header should reflect it's
	// value.
	cfg = DefaultConfig
	cfg.Endpoint = endpoint
	cfg.SSEConfig = SSEConfig{
		Type:                 SSEKMS,
		KMSKeyID:             "key",
		KMSEncryptionContext: map[string]string{"foo": "bar"},
	}
	bkt, err = NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)

	sse, err = bkt.getServerSideEncryption(context.Background())
	testutil.Ok(t, err)
	testutil.Equals(t, encrypt.KMS, sse.Type())

	headers = make(http.Header)
	sse.Marshal(headers)
	wantJson, err = json.Marshal(cfg.SSEConfig.KMSEncryptionContext)
	testutil.Ok(t, err)
	want = base64.StdEncoding.EncodeToString(wantJson)
	testutil.Equals(t, want, headers.Get(encryptionContextHeader))

	// If SSE is configured in the context it should win.
	cfg = DefaultConfig
	cfg.Endpoint = endpoint
	cfg.SSEConfig = SSEConfig{Type: SSES3}
	override, err := encrypt.NewSSEKMS("test", nil)
	testutil.Ok(t, err)

	bkt, err = NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)

	sse, err = bkt.getServerSideEncryption(context.WithValue(context.Background(), sseConfigKey, override))
	testutil.Ok(t, err)
	testutil.Equals(t, encrypt.KMS, sse.Type())
}

type noSizerSpamReader struct {
	n int
}

var _ io.Reader = &noSizerSpamReader{}

func (n *noSizerSpamReader) ObjectSizer() (int64, error) {
	return -1, nil
}

func (n *noSizerSpamReader) Read(p []byte) (int, error) {
	if n.n <= 0 {
		return 0, io.EOF
	}
	var i int
	for i < len(p) && n.n > 0 {
		p[i] = byte(42)
		i++
		n.n -= 1
	}
	return i, nil
}

func TestBucket_Put_PartSizeRespected(t *testing.T) {
	var firstReqResponse, triggeredCondition atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !firstReqResponse.Load() {
			_, err := w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
    <Bucket>example-bucket</Bucket>
    <Key>large-file.zip</Key>
    <UploadId>7f8a9b0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8a</UploadId>
</InitiateMultipartUploadResult>`))
			testutil.Ok(t, err)
			firstReqResponse.Store(true)
			return
		}

		if r.Header.Get("X-Amz-Content-Sha256") == "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" {
			triggeredCondition.Store(true)
			testutil.Equals(t, r.Header.Get("X-Amz-Decoded-Content-Length"), "5242880")
		}
	}))
	defer srv.Close()

	cfg := DefaultConfig
	cfg.Bucket = "test-bucket"
	cfg.Endpoint = srv.Listener.Addr().String()
	cfg.Insecure = true
	cfg.Region = "test123"
	cfg.AccessKey = "test123"
	cfg.SecretKey = "test123"
	cfg.PartSize = 5 * 1024 * 1024

	bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)

	testutil.NotOk(t, bkt.Upload(t.Context(), "foo", &noSizerSpamReader{n: 10 * 1024 * 1024}))
	testutil.Equals(t, true, triggeredCondition.Load())

}

func TestBucket_Get_ShouldReturnErrorIfServerTruncateResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
		w.Header().Set("Content-Length", "100")

		// Write less bytes than the content length.
		_, err := w.Write([]byte("12345"))
		testutil.Ok(t, err)
	}))
	defer srv.Close()

	cfg := DefaultConfig
	cfg.Bucket = "test-bucket"
	cfg.Endpoint = srv.Listener.Addr().String()
	cfg.Insecure = true
	cfg.Region = "test"
	cfg.AccessKey = "test"
	cfg.SecretKey = "test"

	bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)

	reader, err := bkt.Get(context.Background(), "test")
	testutil.Ok(t, err)

	// We expect an error when reading back.
	_, err = io.ReadAll(reader)
	testutil.Equals(t, io.ErrUnexpectedEOF, err)
}

func TestParseConfig_CustomStorageClass(t *testing.T) {
	for _, testCase := range []struct {
		name, storageClassKey string
	}{
		{name: "ProperCase", storageClassKey: "X-Amz-Storage-Class"},
		{name: "UpperCase", storageClassKey: "X-AMZ-STORAGE-CLASS"},
		{name: "LowerCase", storageClassKey: "x-amz-storage-class"},
		{name: "MixedCase", storageClassKey: "X-Amz-sToraGe-Class"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			cfg := DefaultConfig
			cfg.Endpoint = endpoint
			storageClass := "STANDARD_IA"
			cfg.PutUserMetadata[testCase.storageClassKey] = storageClass
			bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
			testutil.Ok(t, err)
			testutil.Equals(t, storageClass, bkt.storageClass)
		})
	}
}

func TestParseConfig_DefaultStorageClassIsZero(t *testing.T) {
	cfg := DefaultConfig
	cfg.Endpoint = endpoint
	bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)
	testutil.Equals(t, "", bkt.storageClass)
}

func TestNewBucketWithErrorRoundTripper(t *testing.T) {
	cfg := DefaultConfig
	cfg.Endpoint = endpoint
	cfg.Bucket = "test"
	bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "test", errutil.WrapWithErrRoundtripper)
	testutil.Ok(t, err)
	_, err = bkt.Get(context.Background(), "test")
	// We expect an error from the RoundTripper
	testutil.NotOk(t, err)
	testutil.Assert(t, errutil.IsMockedError(err), "Expected RoundTripper error, got: %v", err)
}

func TestBucket_IterWithAttributes_EarlyReturnDoesNotLeakGoroutines(t *testing.T) {
	cfg := Config{
		Bucket:    "test-bucket",
		Endpoint:  endpoint,
		Region:    "us-east-1",
		AccessKey: "access-key",
		SecretKey: "secret-key",
	}
	cfg.HTTPConfig.Transport = roundTripperFunc(func(*http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>`)
		for i := 0; i < 100; i++ {
			fmt.Fprintf(w, `<Contents><Key>obj-%d</Key></Contents>`, i)
		}
		fmt.Fprint(w, `</ListBucketResult>`)
		return w.Result(), nil
	})

	errStop := errors.New("stop")
	for _, tc := range []struct {
		name          string
		cancelContext bool
		wantErr       error
	}{
		{
			name:    "callback error",
			wantErr: errStop,
		},
		{
			name:          "context canceled while callback is blocked",
			cancelContext: true,
			wantErr:       context.Canceled,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "iteration-test", nil)
				testutil.Ok(t, err)

				ctx := context.Background()
				var cancel context.CancelFunc
				if tc.cancelContext {
					ctx, cancel = context.WithCancel(ctx)
					defer cancel()
				}
				calls := 0
				err = bkt.IterWithAttributes(ctx, "", func(attrs objstore.IterObjectAttributes) error {
					calls++
					testutil.Equals(t, "obj-0", attrs.Name)
					synctest.Wait()
					if tc.cancelContext {
						cancel()
						synctest.Wait()
					}
					return tc.wantErr
				})
				testutil.Equals(t, tc.wantErr, err)
				testutil.Equals(t, 1, calls)
			})
		})
	}
}

func TestBucket_IterWithAttributes_SizeAndVersionMatchAttributes(t *testing.T) {
	cfg := Config{
		Bucket:    "test-bucket",
		Endpoint:  endpoint,
		Region:    "us-east-1",
		AccessKey: "access-key",
		SecretKey: "secret-key",
	}
	cfg.HTTPConfig.Transport = roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		w := httptest.NewRecorder()
		if r.Method == http.MethodHead {
			w.Header().Set("ETag", `"9b2cf535f27731c974343645a3985328"`)
			w.Header().Set("Content-Length", "11")
			w.Header().Set("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
			return w.Result(), nil
		}
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>`)
		fmt.Fprint(w, `<Contents><Key>obj</Key><Size>11</Size><ETag>&quot;9b2cf535f27731c974343645a3985328&quot;</ETag><LastModified>2015-10-21T07:28:00.000Z</LastModified></Contents>`)
		if r.URL.Query().Get("delimiter") != "" {
			fmt.Fprint(w, `<CommonPrefixes><Prefix>dir/</Prefix></CommonPrefixes>`)
		}
		fmt.Fprint(w, `</ListBucketResult>`)
		return w.Result(), nil
	})
	bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)

	attrs, err := bkt.Attributes(t.Context(), "obj")
	testutil.Ok(t, err)

	var prefixes []string
	testutil.Ok(t, bkt.IterWithAttributes(t.Context(), "", func(it objstore.IterObjectAttributes) error {
		size, ok := it.Size()
		if it.Name == "dir/" {
			prefixes = append(prefixes, it.Name)
			testutil.Assert(t, !ok, "expected no size of prefix")
			testutil.Assert(t, it.Version() == nil, "expected no version of prefix")
			return nil
		}
		testutil.Equals(t, "obj", it.Name)
		testutil.Assert(t, ok, "expected size")
		testutil.Equals(t, attrs.Size, size)
		testutil.Equals(t, attrs.Version, it.Version())
		return nil
	}, objstore.WithSize(), objstore.WithVersion()))
	testutil.Equals(t, []string{"dir/"}, prefixes)
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestBucket_AWSSDKAuth_CredentialErrorDoesNotFallBackToAnonymous(t *testing.T) {
	var s3Requests, stsRequests atomic.Int32

	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s3Requests.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer s3Srv.Close()

	stsSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stsRequests.Add(1)
		w.Header().Set("Content-Type", "text/xml")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`<ErrorResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><Error><Type>Sender</Type><Code>AccessDenied</Code><Message>denied</Message></Error><RequestId>1</RequestId></ErrorResponse>`))
	}))
	defer stsSrv.Close()

	tokenFile := filepath.Join(t.TempDir(), "token")
	testutil.Ok(t, os.WriteFile(tokenFile, []byte("token"), 0o600))

	// Make the AWS SDK default chain resolve only to web identity against the fake STS.
	for _, k := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE"} {
		t.Setenv(k, "")
	}
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "config"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials"))
	t.Setenv("AWS_ENDPOINT_URL_STS", stsSrv.URL)
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", tokenFile)
	t.Setenv("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/test")

	cfg := DefaultConfig
	cfg.Bucket = "test-bucket"
	cfg.Endpoint = s3Srv.Listener.Addr().String()
	cfg.Insecure = true
	cfg.Region = "us-east-1"
	cfg.AWSSDKAuth = true

	bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)

	err = bkt.Upload(context.Background(), "obj", strings.NewReader("data"))
	testutil.NotOk(t, err)
	testutil.Assert(t, strings.Contains(err.Error(), "retrieve AWS SDK credentials"), "expected credential retrieval error, got: %v", err)
	testutil.Assert(t, stsRequests.Load() > 0, "expected STS to be called")
	testutil.Equals(t, int32(0), s3Requests.Load())
}

func TestBucket_DefaultCredentialChain_FallsBackToAnonymous(t *testing.T) {
	var authHeader atomic.Value
	s3Srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authHeader.Store(r.Header.Get("Authorization"))
		w.Header().Set("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
		_, _ = w.Write([]byte("data"))
	}))
	defer s3Srv.Close()

	// Stands in for the IAM provider's metadata endpoint, which never has credentials.
	iamSrv := httptest.NewServer(http.NotFoundHandler())
	defer iamSrv.Close()

	// Leave every provider in the default chain without credentials.
	for _, k := range []string{
		"AWS_ACCESS_KEY_ID", "AWS_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY", "AWS_SECRET_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE",
		"AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "AWS_CONTAINER_CREDENTIALS_FULL_URI",
	} {
		t.Setenv(k, "")
	}
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials"))

	cfg := DefaultConfig
	cfg.Bucket = "test-bucket"
	cfg.Endpoint = s3Srv.Listener.Addr().String()
	cfg.STSEndpoint = iamSrv.URL
	cfg.Insecure = true
	cfg.Region = "us-east-1"

	bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)

	r, err := bkt.Get(context.Background(), "obj")
	testutil.Ok(t, err)
	defer r.Close()
	body, err := io.ReadAll(r)
	testutil.Ok(t, err)

	testutil.Equals(t, "data", string(body))
	testutil.Equals(t, "", authHeader.Load())
}

func TestBucket_putObjectOptions(t *testing.T) {
	const (
		partSize = 64 * 1024 * 1024
		mib      = 1024 * 1024
	)
	ifMatch := objstore.UploadObjectParams{Condition: &objstore.ObjectVersion{Type: objstore.ETag, Value: "etag"}}
	ifNotExists := objstore.UploadObjectParams{IfNotExists: true}

	for _, tc := range []struct {
		name                 string
		disableMultipart     bool
		size                 int64
		uploadOpts           objstore.UploadObjectParams
		wantDisableMultipart bool
		wantPartSize         uint64
		wantHeader           http.Header
	}{
		{name: "plain upload under the part size keeps multipart enabled with the default part size", size: mib, wantPartSize: 0},
		{name: "plain upload over 16 MiB keeps multipart enabled", size: 17 * mib, wantPartSize: 0},
		{name: "plain upload over the part size uses the configured part size", size: partSize + 1, wantPartSize: partSize},
		{name: "plain upload of unknown size keeps the configured part size", size: -1, wantPartSize: partSize},
		{name: "plain upload keeps multipart disabled when the config disables it", disableMultipart: true, size: 17 * mib, wantDisableMultipart: true},
		{name: "if-match upload under 16 MiB disables multipart", size: mib, uploadOpts: ifMatch, wantDisableMultipart: true, wantHeader: http.Header{"If-Match": {`"etag"`}}},
		{name: "if-match upload over 16 MiB disables multipart", size: 17 * mib, uploadOpts: ifMatch, wantDisableMultipart: true, wantHeader: http.Header{"If-Match": {`"etag"`}}},
		{name: "if-match upload over the part size disables multipart", size: partSize + 1, uploadOpts: ifMatch, wantDisableMultipart: true, wantPartSize: partSize, wantHeader: http.Header{"If-Match": {`"etag"`}}},
		{name: "if-match upload at the single PUT limit disables multipart", size: maxSinglePutObjectSize, uploadOpts: ifMatch, wantDisableMultipart: true, wantPartSize: partSize, wantHeader: http.Header{"If-Match": {`"etag"`}}},
		{name: "if-not-exists upload over 16 MiB disables multipart", size: 17 * mib, uploadOpts: ifNotExists, wantDisableMultipart: true, wantHeader: http.Header{"If-None-Match": {"*"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bkt := &Bucket{disableMultipart: tc.disableMultipart, partSize: partSize}

			got, err := bkt.putObjectOptions(tc.size, tc.uploadOpts, nil)
			testutil.Ok(t, err)
			testutil.Equals(t, tc.wantDisableMultipart, got.DisableMultipart)
			testutil.Equals(t, tc.wantPartSize, got.PartSize)
			for k := range tc.wantHeader {
				testutil.Equals(t, tc.wantHeader.Get(k), got.Header().Get(k))
			}
		})
	}

	for _, tc := range []struct {
		name       string
		size       int64
		uploadOpts objstore.UploadObjectParams
		wantErr    string
	}{
		{name: "if-match upload over the single PUT limit returns an error", size: maxSinglePutObjectSize + 1, uploadOpts: ifMatch, wantErr: "exceeds the single PutObject limit"},
		{name: "if-not-exists upload over the single PUT limit returns an error", size: maxSinglePutObjectSize + 1, uploadOpts: ifNotExists, wantErr: "exceeds the single PutObject limit"},
		{name: "if-match upload of unknown size returns an error", size: -1, uploadOpts: ifMatch, wantErr: "needs a known object size"},
		{name: "if-not-exists upload of unknown size returns an error", size: -1, uploadOpts: ifNotExists, wantErr: "needs a known object size"},
		{name: "if-none-match upload with an ETag returns an unsupported option error", size: mib, uploadOpts: objstore.UploadObjectParams{IfNotMatch: true, Condition: ifMatch.Condition}, wantErr: objstore.ErrUploadOptionNotSupported.Error()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bkt := &Bucket{partSize: partSize}

			_, err := bkt.putObjectOptions(tc.size, tc.uploadOpts, nil)
			testutil.NotOk(t, err)
			testutil.Assert(t, strings.Contains(err.Error(), tc.wantErr), "expected error containing %q, got %v", tc.wantErr, err)
		})
	}
}

// sizedReader is an objstore.ObjectSizer that reports size, and no error.
type sizedReader struct {
	io.Reader
	size int64
}

func (r sizedReader) ObjectSize() (int64, error) { return r.size, nil }

// recordedRequest is a request that a conditional upload test received.
type recordedRequest struct {
	method        string
	query         url.Values
	header        http.Header
	contentLength int64
	bodyLength    int
}

func TestBucket_UploadConditional(t *testing.T) {
	const mib = 1024 * 1024
	body := bytes.Repeat([]byte("a"), 17*mib)
	ifMatch := objstore.WithIfMatch(&objstore.ObjectVersion{Type: objstore.ETag, Value: "original-etag"})

	// newBucket returns a bucket whose requests go to respond. It records
	// every request in the test goroutine that calls Upload.
	newBucket := func(t *testing.T, status int, respBody string) (*Bucket, *[]recordedRequest) {
		var requests []recordedRequest
		cfg := DefaultConfig
		cfg.Bucket = "conditional-upload-bucket"
		cfg.Endpoint = endpoint
		cfg.Region = "us-east-1"
		cfg.AccessKey = "access-key"
		cfg.SecretKey = "secret-key"
		cfg.HTTPConfig.Transport = roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			var n int64
			if r.Body != nil {
				var err error
				if n, err = io.Copy(io.Discard, r.Body); err != nil {
					return nil, err
				}
			}
			requests = append(requests, recordedRequest{method: r.Method, query: r.URL.Query(), header: r.Header.Clone(), contentLength: r.ContentLength, bodyLength: int(n)})

			w := httptest.NewRecorder()
			if status != http.StatusOK {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(status)
				fmt.Fprint(w, respBody)
				return w.Result(), nil
			}
			w.Header().Set("ETag", `"new"`)
			return w.Result(), nil
		})
		bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "conditional-upload", nil)
		testutil.Ok(t, err)
		return bkt, &requests
	}

	requireSinglePut := func(t *testing.T, requests []recordedRequest, wantHeader, wantValue string) {
		t.Helper()
		testutil.Equals(t, 1, len(requests))
		put := requests[0]
		testutil.Equals(t, http.MethodPut, put.method)
		testutil.Assert(t, !put.query.Has("uploadId") && !put.query.Has("uploads"), "expected a single PUT, got query %v", put.query)
		testutil.Equals(t, int64(len(body)), put.contentLength)
		testutil.Equals(t, len(body), put.bodyLength)
		testutil.Assert(t, put.header.Get("Content-Md5") != "", "expected a Content-Md5 header")
		testutil.Equals(t, wantValue, put.header.Get(wantHeader))
	}

	for _, tc := range []struct {
		name       string
		reader     func() io.Reader
		opt        objstore.ObjectUploadOption
		wantHeader string
		wantValue  string
	}{
		{
			name:       "if-match upload of known size over 16 MiB is sent as a single PUT",
			reader:     func() io.Reader { return bytes.NewReader(body) },
			opt:        ifMatch,
			wantHeader: "If-Match",
			wantValue:  `"original-etag"`,
		},
		{
			name:       "if-not-exists upload of known size over 16 MiB is sent as a single PUT",
			reader:     func() io.Reader { return bytes.NewReader(body) },
			opt:        objstore.WithIfNotExists(),
			wantHeader: "If-None-Match",
			wantValue:  "*",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bkt, requests := newBucket(t, http.StatusOK, "")

			testutil.Ok(t, bkt.Upload(context.Background(), "conditional-upload-object", tc.reader(), tc.opt))
			requireSinglePut(t, *requests, tc.wantHeader, tc.wantValue)
		})
	}

	t.Run("if-match upload from a bytes.Buffer over 16 MiB is sent as a single PUT and drains the buffer", func(t *testing.T) {
		bkt, requests := newBucket(t, http.StatusOK, "")
		buf := bytes.NewBuffer(slices.Clone(body))

		testutil.Ok(t, bkt.Upload(context.Background(), "conditional-upload-object", buf, ifMatch))
		requireSinglePut(t, *requests, "If-Match", `"original-etag"`)
		testutil.Equals(t, 0, buf.Len())
	})

	for _, tc := range []struct {
		name   string
		reader io.Reader
	}{
		// objstore.TryToGetSize cannot get the size of an io.MultiReader.
		{name: "conditional upload of unknown size returns an error and sends nothing", reader: io.MultiReader(bytes.NewReader(body))},
		{name: "conditional upload from a reader that reports a negative size returns an error and sends nothing", reader: sizedReader{Reader: bytes.NewReader(body), size: -1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bkt, requests := newBucket(t, http.StatusOK, "")

			err := bkt.Upload(context.Background(), "conditional-upload-object", tc.reader, ifMatch)
			testutil.NotOk(t, err)
			testutil.Assert(t, strings.Contains(err.Error(), "needs a reader of known size"), "expected the known size error, got %v", err)
			testutil.Equals(t, 0, len(*requests))
		})
	}

	t.Run("if-match upload from a bytes.Buffer that fails empties the buffer and detaches it from the request body", func(t *testing.T) {
		bkt, _ := newBucket(t, http.StatusPreconditionFailed, `<Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold</Message></Error>`)
		buf := bytes.NewBuffer(slices.Clone(body))
		sent := buf.Bytes()

		testutil.NotOk(t, bkt.Upload(context.Background(), "conditional-upload-object", buf, ifMatch))
		testutil.Equals(t, 0, buf.Len())

		// net/http can still read the request body after Upload returns, so a
		// write to buf must not change the bytes of the request.
		buf.WriteString("x")
		testutil.Equals(t, byte('a'), sent[0])
	})

	t.Run("if-match upload that fails the precondition returns an error that IsConditionNotMetErr detects", func(t *testing.T) {
		bkt, _ := newBucket(t, http.StatusPreconditionFailed, `<Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold</Message></Error>`)

		err := bkt.Upload(context.Background(), "conditional-upload-object", bytes.NewReader(body), ifMatch)
		testutil.NotOk(t, err)
		testutil.Assert(t, bkt.IsConditionNotMetErr(err), "expected a condition not met error, got %v", err)
	})

	t.Run("conditional upload that is too large for a single PUT returns an error that says so", func(t *testing.T) {
		bkt, _ := newBucket(t, http.StatusBadRequest, `<Error><Code>EntityTooLarge</Code><Message>Your proposed upload exceeds the maximum allowed object size.</Message></Error>`)

		err := bkt.Upload(context.Background(), "conditional-upload-object", bytes.NewReader(body), ifMatch)
		testutil.NotOk(t, err)
		testutil.Assert(t, strings.Contains(err.Error(), "must fit in a single PutObject call (at most 5368709120 bytes on AWS S3, or less on some S3-compatible stores"), "expected the single PutObject error, got %v", err)
	})
}

func TestParseConfig_STSTimeout(t *testing.T) {
	cfg, err := parseConfig([]byte(`bucket: abcd`))
	testutil.Ok(t, err)
	testutil.Equals(t, 30*time.Second, time.Duration(cfg.STSTimeout))

	cfg, err = parseConfig([]byte(`bucket: abcd
sts_timeout: 7s`))
	testutil.Ok(t, err)
	testutil.Equals(t, 7*time.Second, time.Duration(cfg.STSTimeout))
}

func TestBucket_Upload_STSTimeout(t *testing.T) {
	var stsRequests atomic.Int32
	release := make(chan struct{})
	sts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stsRequests.Inc()
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() {
		close(release)
		sts.CloseClientConnections()
		sts.Close()
	})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(srv.Close)

	tokenFile := filepath.Join(t.TempDir(), "token")
	testutil.Ok(t, os.WriteFile(tokenFile, []byte("token"), 0o600))
	for _, k := range []string{"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_ACCESS_KEY", "AWS_SECRET_KEY", "AWS_SESSION_TOKEN"} {
		t.Setenv(k, "")
	}
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "credentials"))
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", tokenFile)
	t.Setenv("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/test")

	cfg := DefaultConfig
	cfg.Bucket = "sts-bucket"
	cfg.Endpoint = srv.Listener.Addr().String()
	cfg.Insecure = true
	cfg.Region = "us-east-1"
	cfg.STSEndpoint = sts.URL
	cfg.STSTimeout = model.Duration(500 * time.Millisecond)
	bkt, err := NewBucketWithConfig(log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = bkt.Upload(context.Background(), "test", strings.NewReader("data"))
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("upload did not return while STS never answers")
	}
	testutil.Assert(t, stsRequests.Load() > 0, "expected the upload to request credentials from STS")
}
