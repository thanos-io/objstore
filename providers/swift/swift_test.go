// Copyright (c) The Thanos Authors.
// Licensed under the Apache License 2.0.

package swift

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/efficientgo/core/testutil"
	"github.com/go-kit/log"
	"github.com/ncw/swift/swifttest"
	"github.com/pkg/errors"
	"github.com/prometheus/common/model"

	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/errutil"
)

func TestParseConfig(t *testing.T) {
	input := []byte(`auth_url: http://identity.something.com/v3
username: thanos
user_domain_name: userDomain
project_name: thanosProject
project_domain_name: projectDomain`)

	cfg, err := parseConfig(input)
	testutil.Ok(t, err)

	testutil.Equals(t, "http://identity.something.com/v3", cfg.AuthUrl)
	testutil.Equals(t, "thanos", cfg.Username)
	testutil.Equals(t, "userDomain", cfg.UserDomainName)
	testutil.Equals(t, "thanosProject", cfg.ProjectName)
	testutil.Equals(t, "projectDomain", cfg.ProjectDomainName)
}

func TestParseConfigFail(t *testing.T) {
	input := []byte(`auth_url: http://identity.something.com/v3
tenant_name: something`)

	_, err := parseConfig(input)
	// Must result in unmarshal error as there's no `tenant_name` in SwiftConfig.
	testutil.NotOk(t, err)
}

func TestParseConfig_HTTPConfig(t *testing.T) {
	input := []byte(`auth_url: http://identity.something.com/v3
username: thanos
user_domain_name: userDomain
project_name: thanosProject
project_domain_name: projectDomain
http_config:
  tls_config:
    ca_file: /certs/ca.crt
    cert_file: /certs/cert.crt
    key_file: /certs/key.key
    server_name: server
    insecure_skip_verify: false`)
	cfg, err := parseConfig([]byte(input))

	testutil.Ok(t, err)

	testutil.Equals(t, "http://identity.something.com/v3", cfg.AuthUrl)
	testutil.Equals(t, "thanos", cfg.Username)
	testutil.Equals(t, "userDomain", cfg.UserDomainName)
	testutil.Equals(t, "thanosProject", cfg.ProjectName)
	testutil.Equals(t, "projectDomain", cfg.ProjectDomainName)
	testutil.Equals(t, model.Duration(90*time.Second), cfg.HTTPConfig.IdleConnTimeout)
	testutil.Equals(t, model.Duration(2*time.Minute), cfg.HTTPConfig.ResponseHeaderTimeout)
	testutil.Equals(t, false, cfg.HTTPConfig.InsecureSkipVerify)
	testutil.Equals(t, false, cfg.HTTPConfig.ForceAttemptHTTP2)

}

func TestNewBucketWithErrorRoundTripper(t *testing.T) {
	config := DefaultConfig
	config.AuthUrl = "http://identity.something.com/v3"
	_, err := NewContainerFromConfig(log.NewNopLogger(), &config, false, errutil.WrapWithErrRoundtripper)

	// We expect an error from the RoundTripper
	testutil.NotOk(t, err)
	testutil.Assert(t, errutil.IsMockedError(err), "Expected RoundTripper error, got: %v", err)
}

// shortPages truncates every object listing to maxNames.
type shortPages struct {
	http.RoundTripper
	maxNames int
}

func (s shortPages) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := s.RoundTripper.RoundTrip(req)
	if err != nil || req.Method != http.MethodGet || !req.URL.Query().Has("limit") {
		return resp, err
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if err := resp.Body.Close(); err != nil {
		return nil, err
	}
	names := bytes.SplitAfter(body, []byte("\n"))
	page := bytes.Join(names[:min(s.maxNames, len(names))], nil)
	resp.Body = io.NopCloser(bytes.NewReader(page))
	resp.ContentLength = int64(len(page))
	resp.Header.Del("Content-Length")
	return resp, nil
}

type ignoreMarker struct{ http.RoundTripper }

func (i ignoreMarker) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	q := req.URL.Query()
	q.Del("marker")
	req.URL.RawQuery = q.Encode()
	return i.RoundTripper.RoundTrip(req)
}

func newSwiftTestContainer(t *testing.T, objects []string, wrap func(http.RoundTripper) http.RoundTripper) *Container {
	t.Helper()

	srv, err := swifttest.NewSwiftServer("localhost")
	testutil.Ok(t, err)
	t.Cleanup(srv.Close)

	config := DefaultConfig
	config.AuthUrl = srv.AuthURL
	config.Username = swifttest.TEST_ACCOUNT
	config.Password = swifttest.TEST_ACCOUNT
	config.ContainerName = "test"
	c, err := NewContainerFromConfig(log.NewNopLogger(), &config, true, wrap)
	testutil.Ok(t, err)

	for _, name := range objects {
		testutil.Ok(t, c.Upload(context.Background(), name, strings.NewReader("x")))
	}
	return c
}

func iterNames(t *testing.T, c *Container, dir string, opts ...objstore.IterOption) []string {
	t.Helper()

	var names []string
	testutil.Ok(t, c.Iter(context.Background(), dir, func(name string) error {
		if slices.Contains(names, name) {
			return errors.Errorf("%s listed twice", name)
		}
		names = append(names, name)
		return nil
	}, opts...))
	return names
}

func TestContainer_Iter_ShortPages(t *testing.T) {
	objects := []string{"a/1", "a/2", "a/3", "b/1", "c", "d", "e", "segments/1", "z"}
	c := newSwiftTestContainer(t, objects, func(rt http.RoundTripper) http.RoundTripper {
		return shortPages{RoundTripper: rt, maxNames: 2}
	})

	testutil.Equals(t, []string{"a/", "b/", "c", "d", "e", "z"}, iterNames(t, c, ""))
	testutil.Equals(t, []string{"a/1", "a/2", "a/3"}, iterNames(t, c, "a"))
	testutil.Equals(t, objects, iterNames(t, c, "", objstore.WithRecursiveIter()))
}

func TestContainer_Iter_IgnoredMarker(t *testing.T) {
	objects := []string{"a", "b"}
	c := newSwiftTestContainer(t, objects, func(rt http.RoundTripper) http.RoundTripper {
		return ignoreMarker{rt}
	})

	testutil.Equals(t, objects, iterNames(t, c, ""))
}
