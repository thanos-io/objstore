// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package gcs

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/fullstorydev/emulators/storage/gcsemu"
	"github.com/go-kit/log"
	"github.com/prometheus/common/model"
	"github.com/thanos-io/objstore/errutil"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

func TestBucket_Get_ShouldReturnErrorIfServerTruncateResponse(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Last-Modified", "Wed, 21 Oct 2015 07:28:00 GMT")
		w.Header().Set("Content-Length", "100")

		// Write less bytes than the content length.
		_, err := w.Write([]byte("12345"))
		testutil.Ok(t, err)
	}))
	defer srv.Close()

	os.Setenv("STORAGE_EMULATOR_HOST", srv.Listener.Addr().String())

	cfg := Config{
		Bucket:         "test-bucket",
		ServiceAccount: "",
	}

	// NewBucketWithConfig wraps newBucket and processes HTTP options. Can skip for test.
	bkt, err := newBucket(context.Background(), log.NewNopLogger(), cfg, []option.ClientOption{})
	testutil.Ok(t, err)

	reader, err := bkt.Get(context.Background(), "test")
	testutil.Ok(t, err)

	// We expect an error when reading back.
	_, err = io.ReadAll(reader)
	testutil.NotOk(t, err)
	testutil.Equals(t, "storage: partial request not satisfied", err.Error())
}

func TestNewBucketWithConfig_ShouldCreateGRPC(t *testing.T) {
	cfg := Config{
		Bucket:         "test-bucket",
		ServiceAccount: "",
		UseGRPC:        true,
	}

	svr, err := gcsemu.NewServer("127.0.0.1:0", gcsemu.Options{})
	testutil.Ok(t, err)
	err = os.Setenv("STORAGE_EMULATOR_HOST", svr.Addr)
	testutil.Ok(t, err)
	err = os.Setenv("GCS_EMULATOR_HOST", svr.Addr)
	testutil.Ok(t, err)
	err = os.Setenv("STORAGE_EMULATOR_HOST_GRPC", svr.Addr)
	testutil.Ok(t, err)

	bkt, err := NewBucketWithConfig(context.Background(), log.NewNopLogger(), cfg, "test-bucket", nil)
	testutil.Ok(t, err)

	// Check if the bucket is created.
	testutil.Assert(t, bkt != nil, "expected bucket to be created")
}

func TestParseConfig_ChunkSize(t *testing.T) {
	for _, tc := range []struct {
		name       string
		input      string
		assertions func(cfg Config)
	}{
		{
			name:  "DefaultConfig",
			input: `bucket: abcd`,
			assertions: func(cfg Config) {
				testutil.Equals(t, cfg.ChunkSizeBytes, 0)
			},
		},
		{
			name: "CustomConfig",
			input: `bucket: abcd
chunk_size_bytes: 1024`,
			assertions: func(cfg Config) {
				testutil.Equals(t, cfg.ChunkSizeBytes, 1024)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parseConfig([]byte(tc.input))
			testutil.Ok(t, err)
			tc.assertions(cfg)
		})
	}
}

func TestParseConfig_HTTPConfig(t *testing.T) {
	for _, tc := range []struct {
		name       string
		input      string
		assertions func(cfg Config)
	}{
		{
			name:  "DefaultHTTPConfig",
			input: `bucket: abcd`,
			assertions: func(cfg Config) {
				testutil.Equals(t, cfg.HTTPConfig.IdleConnTimeout, model.Duration(90*time.Second))
				testutil.Equals(t, cfg.HTTPConfig.ResponseHeaderTimeout, model.Duration(2*time.Minute))
				testutil.Equals(t, cfg.HTTPConfig.InsecureSkipVerify, false)
				testutil.Equals(t, cfg.HTTPConfig.ForceAttemptHTTP2, false)
			},
		},
		{
			name: "CustomHTTPConfig",
			input: `bucket: abcd
http_config:
  insecure_skip_verify: true
  idle_conn_timeout: 50s
  response_header_timeout: 1m
  force_attempt_http2: true`,
			assertions: func(cfg Config) {
				testutil.Equals(t, cfg.HTTPConfig.IdleConnTimeout, model.Duration(50*time.Second))
				testutil.Equals(t, cfg.HTTPConfig.ResponseHeaderTimeout, model.Duration(1*time.Minute))
				testutil.Equals(t, cfg.HTTPConfig.InsecureSkipVerify, true)
				testutil.Equals(t, cfg.HTTPConfig.ForceAttemptHTTP2, true)
			},
		},
		{
			name: "CustomHTTPConfigWithTLS",
			input: `bucket: abcd
http_config:
  tls_config:
    ca_file: /certs/ca.crt
    cert_file: /certs/cert.crt
    key_file: /certs/key.key
    server_name: server
    insecure_skip_verify: false`,
			assertions: func(cfg Config) {
				testutil.Equals(t, "/certs/ca.crt", cfg.HTTPConfig.TLSConfig.CAFile)
				testutil.Equals(t, "/certs/cert.crt", cfg.HTTPConfig.TLSConfig.CertFile)
				testutil.Equals(t, "/certs/key.key", cfg.HTTPConfig.TLSConfig.KeyFile)
				testutil.Equals(t, "server", cfg.HTTPConfig.TLSConfig.ServerName)
				testutil.Equals(t, false, cfg.HTTPConfig.TLSConfig.InsecureSkipVerify)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parseConfig([]byte(tc.input))
			testutil.Ok(t, err)
			tc.assertions(cfg)
		})
	}
}

func TestParseConfig_Endpoint(t *testing.T) {
	for _, tc := range []struct {
		name       string
		input      string
		assertions func(cfg Config)
	}{
		{
			name:  "DefaultEndpoint",
			input: `bucket: abcd`,
			assertions: func(cfg Config) {
				testutil.Equals(t, "", cfg.Endpoint)
			},
		},
		{
			name: "CustomEndpoint",
			input: `bucket: abcd
endpoint: https://storage.europe-west3.rep.googleapis.com`,
			assertions: func(cfg Config) {
				testutil.Equals(t, "https://storage.europe-west3.rep.googleapis.com", cfg.Endpoint)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := parseConfig([]byte(tc.input))
			testutil.Ok(t, err)
			tc.assertions(cfg)
		})
	}
}

func TestNormalizeEndpoint(t *testing.T) {
	const regional = "https://storage.europe-west3.rep.googleapis.com"
	for _, tc := range []struct {
		name     string
		endpoint string
		useGRPC  bool
		expected string
		wantErr  bool
	}{
		{
			name:     "RegionalEndpointGetsAPIPath",
			endpoint: regional,
			expected: regional + "/storage/v1/",
		},
		{
			name:     "TrailingSlashAdded",
			endpoint: regional + "/storage/v1",
			expected: regional + "/storage/v1/",
		},
		{
			name:     "ExplicitPathKept",
			endpoint: "http://localhost:4443/custom/",
			expected: "http://localhost:4443/custom/",
		},
		{
			name:     "MissingSchemeRejected",
			endpoint: "storage.googleapis.com",
			wantErr:  true,
		},
		{
			name:     "GRPCHostPortKept",
			endpoint: "storage.googleapis.com:443",
			useGRPC:  true,
			expected: "storage.googleapis.com:443",
		},
		{
			name:     "GRPCWithSchemeRejected",
			endpoint: regional,
			useGRPC:  true,
			wantErr:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := normalizeEndpoint(tc.endpoint, tc.useGRPC)
			if tc.wantErr {
				testutil.NotOk(t, err)
				return
			}
			testutil.Ok(t, err)
			testutil.Equals(t, tc.expected, got)
		})
	}
}

func TestNewBucketWithConfig_CustomEndpoint(t *testing.T) {
	svr, err := gcsemu.NewServer("127.0.0.1:0", gcsemu.Options{})
	testutil.Ok(t, err)
	defer svr.Close()

	// Otherwise the client picks up the emulator host from the environment and the
	// request we assert on never leaves for the configured endpoint.
	t.Setenv("STORAGE_EMULATOR_HOST", "")

	var (
		mu   sync.Mutex
		urls []string
	)
	wrapRoundtripper := func(rt http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			mu.Lock()
			urls = append(urls, r.URL.String())
			mu.Unlock()
			return rt.RoundTrip(r)
		})
	}

	cfg := Config{
		Bucket:   "test-bucket",
		Endpoint: "http://" + svr.Addr,
		noAuth:   true,
	}

	bkt, err := NewBucketWithConfig(context.Background(), log.NewNopLogger(), cfg, "test", wrapRoundtripper)
	testutil.Ok(t, err)
	defer bkt.Close()

	// Exists issues a real request, so this fails if the endpoint is dropped or the
	// JSON API path is missing.
	_, err = bkt.Exists(context.Background(), "test-object")
	testutil.Ok(t, err)

	mu.Lock()
	defer mu.Unlock()
	testutil.Assert(t, len(urls) > 0, "expected a request to the custom endpoint")
	for _, u := range urls {
		testutil.Assert(t, strings.HasPrefix(u, "http://"+svr.Addr+"/storage/v1/"), "request went to unexpected url %q", u)
	}
}

func TestNewBucketWithConfig_CustomEndpoint_GRPC(t *testing.T) {
	svr, err := gcsemu.NewServer("127.0.0.1:0", gcsemu.Options{})
	testutil.Ok(t, err)
	defer svr.Close()

	t.Setenv("STORAGE_EMULATOR_HOST", "")

	cfg := Config{
		Bucket:   "test-bucket",
		UseGRPC:  true,
		Endpoint: svr.Addr,
		noAuth:   true,
	}

	bkt, err := NewBucketWithConfig(context.Background(), log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(t, err)
	testutil.Assert(t, bkt != nil, "expected bucket to be created with custom grpc endpoint")
}

func TestNewBucketWithConfig_CustomEndpointGRPCRejectsURL(t *testing.T) {
	cfg := Config{
		Bucket:   "test-bucket",
		UseGRPC:  true,
		Endpoint: "https://storage.europe-west3.rep.googleapis.com",
		noAuth:   true,
	}

	_, err := NewBucketWithConfig(context.Background(), log.NewNopLogger(), cfg, "test", nil)
	testutil.NotOk(t, err)
	testutil.Assert(t, strings.Contains(err.Error(), "host:port"), "unexpected error: %v", err)
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestNewBucketWithErrorRoundTripper(t *testing.T) {
	cfg := Config{
		Bucket:         "test-bucket",
		ServiceAccount: "",
		UseGRPC:        false,
		noAuth:         true,
	}
	svr, err := gcsemu.NewServer("127.0.0.1:0", gcsemu.Options{})
	testutil.Ok(t, err)
	defer svr.Close()
	err = os.Setenv("STORAGE_EMULATOR_HOST", svr.Addr)
	testutil.Ok(t, err)

	bkt, err := NewBucketWithConfig(context.Background(), log.NewNopLogger(), cfg, "test-bucket", errutil.WrapWithErrRoundtripper)
	testutil.Ok(t, err)
	_, err = bkt.Get(context.Background(), "test-bucket")
	testutil.NotOk(t, err)
	testutil.Assert(t, errutil.IsMockedError(err), "Expected RoundTripper error, got: %v", err)
}

func TestBucket_Upload_KnownSizeBelowChunkSizeIsSingleRequest(t *testing.T) {
	svr, err := gcsemu.NewServer("127.0.0.1:0", gcsemu.Options{})
	testutil.Ok(t, err)
	defer svr.Close()

	t.Setenv("STORAGE_EMULATOR_HOST", "")

	var (
		mu          sync.Mutex
		uploadTypes []string
	)
	wrapRoundtripper := func(rt http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			uploadType := r.URL.Query().Get("uploadType")
			if uploadType == "" {
				return rt.RoundTrip(r)
			}
			mu.Lock()
			uploadTypes = append(uploadTypes, uploadType)
			mu.Unlock()
			if uploadType != "multipart" {
				return nil, fmt.Errorf("unexpected %s upload", uploadType)
			}
			return rt.RoundTrip(r)
		})
	}

	cfg := Config{
		Bucket:   "test-bucket",
		Endpoint: "http://" + svr.Addr,
		noAuth:   true,
	}
	bkt, err := NewBucketWithConfig(context.Background(), log.NewNopLogger(), cfg, "test", wrapRoundtripper)
	testutil.Ok(t, err)
	defer bkt.Close()

	for _, size := range []int{
		0,
		1,
		googleapi.MinUploadChunkSize - 1,
		googleapi.MinUploadChunkSize,
		472_000,
		googleapi.DefaultUploadChunkSize - 1,
	} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			mu.Lock()
			uploadTypes = nil
			mu.Unlock()

			payload := bytes.Repeat([]byte{0xab}, size)
			testutil.Ok(t, bkt.Upload(context.Background(), "test-object", bytes.NewReader(payload)))

			mu.Lock()
			testutil.Equals(t, []string{"multipart"}, uploadTypes)
			mu.Unlock()

			rc, err := bkt.Get(context.Background(), "test-object")
			testutil.Ok(t, err)
			defer rc.Close()
			got, err := io.ReadAll(rc)
			testutil.Ok(t, err)
			testutil.Equals(t, payload, got)
		})
	}
}

func BenchmarkBucket_Upload(b *testing.B) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"bucket":"test-bucket","name":"test-object"}`)
	}))
	defer srv.Close()

	b.Setenv("STORAGE_EMULATOR_HOST", "")

	cfg := Config{
		Bucket:   "test-bucket",
		Endpoint: srv.URL,
		noAuth:   true,
	}
	bkt, err := NewBucketWithConfig(context.Background(), log.NewNopLogger(), cfg, "test", nil)
	testutil.Ok(b, err)
	defer bkt.Close()

	for _, size := range []int{64 << 10, 472_000, 4 << 20} {
		payload := bytes.Repeat([]byte{0xab}, size)
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(size))
			for b.Loop() {
				if err := bkt.Upload(context.Background(), "test-object", bytes.NewReader(payload)); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
