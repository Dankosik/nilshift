//go:build integration

package seaweed

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/cenkalti/backoff/v7"

	"example.com/backend/tests/fixtures/mtls"
)

const (
	image  = "chrislusf/seaweedfs:4.59@sha256:99e4fa17c0e5e449e75faa67957a6216b4c342f9c5ab868474c25d5f028c3aef"
	Bucket = "private-attachments"
	Region = "us-east-1"
)

type Server struct {
	Endpoint, CAFile      string
	Operator, API, Worker aws.Credentials
	container             string
	http                  *http.Client
}

func Start(t testing.TB) *Server {
	t.Helper()
	if !strings.HasPrefix(docker(t, "context", "inspect", "--format", "{{(index .Endpoints \"docker\").Host}}"), "unix://") {
		t.Fatal("SeaweedFS requires a local Docker socket")
	}
	dir := t.TempDir()
	if err := mtls.Write(dir); err != nil {
		t.Fatal(err)
	}
	s := &Server{CAFile: filepath.Join(dir, "ca.pem")}
	s.writeConfig(t, dir)
	pool := x509.NewCertPool()
	ca, err := os.ReadFile(s.CAFile)
	if err != nil || !pool.AppendCertsFromPEM(ca) {
		t.Fatal("cannot read SeaweedFS CA")
	}
	s.http = &http.Client{
		Transport:     &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}},
		Timeout:       10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	t.Cleanup(s.http.CloseIdleConnections)
	s.container = docker(t, "create", "--publish", "127.0.0.1::8333", "--user", fmt.Sprintf("%d:%d", os.Getuid(), os.Getgid()),
		"--cap-drop=ALL", "--security-opt=no-new-privileges", "--read-only", "--tmpfs", "/tmp", "--tmpfs", "/data:mode=1777",
		"--mount", "type=bind,src="+dir+",dst=/config,readonly", "--entrypoint", "weed", image,
		"-v=0", "-logtostderr", "-stderrthreshold=FATAL", "server", "-ip=127.0.0.1", "-dir=/data", "-volume.max=16", "-master.volumeSizeLimitMB=32",
		"-s3", "-s3.ip.bind=0.0.0.0", "-s3.config=/config/s3.json", "-s3.region="+Region,
		"-s3.cert.file=/config/server.pem", "-s3.key.file=/config/server.key", "-s3.autoCreateBucket=false", "-s3.iam=false")
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), time.Minute)
		defer cancel()
		if err := exec.CommandContext(ctx, "docker", "rm", "-fv", s.container).Run(); err != nil {
			t.Errorf("remove SeaweedFS: %v", err)
		}
	})
	docker(t, "start", s.container)
	addr, err := netip.ParseAddrPort(docker(t, "port", s.container, "8333/tcp"))
	if err != nil || !addr.Addr().IsLoopback() {
		t.Fatal("expected a single loopback SeaweedFS port")
	}
	s.Endpoint = "https://" + addr.String()
	s.prepare(t)
	return s
}

func (s *Server) prepare(t testing.TB) {
	t.Helper()
	operator := s.Client(s.Operator)
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	_, err := backoff.Retry(ctx, func() (*s3.ListBucketsOutput, error) {
		return operator.ListBuckets(ctx, &s3.ListBucketsInput{})
	}, backoff.WithBackOff(backoff.NewConstantBackOff(200*time.Millisecond)), backoff.WithMaxElapsedTime(0))
	if err != nil {
		t.Fatalf("SeaweedFS startup: %T", err)
	}
	if _, err := operator.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(Bucket)}); err != nil {
		t.Fatalf("create bucket: %T", err)
	}
	if _, err := operator.PutBucketVersioning(ctx, &s3.PutBucketVersioningInput{
		Bucket: aws.String(Bucket), VersioningConfiguration: &types.VersioningConfiguration{Status: types.BucketVersioningStatusEnabled},
	}); err != nil {
		t.Fatalf("enable versioning: %T", err)
	}
	probe := aws.String("readiness")
	res, err := operator.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(Bucket), Key: probe, Body: strings.NewReader("ready"),
	})
	if err != nil || aws.ToString(res.VersionId) == "" || aws.ToString(res.VersionId) == "null" {
		t.Fatalf("SeaweedFS not ready for versioned writes: %T", err)
	}
	if _, err := operator.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(Bucket), Key: probe, VersionId: res.VersionId,
	}); err != nil {
		t.Fatalf("remove SeaweedFS probe: %T", err)
	}
	d := tls.Dialer{Config: &tls.Config{RootCAs: x509.NewCertPool(), MinVersion: tls.VersionTLS12}}
	conn, err := d.DialContext(ctx, "tcp", strings.TrimPrefix(s.Endpoint, "https://"))
	if err == nil {
		_ = conn.Close()
	}
	if _, ok := errors.AsType[x509.UnknownAuthorityError](err); !ok {
		t.Fatalf("expected untrusted certificate: %T", err)
	}
}

func (s *Server) Client(role aws.Credentials) *s3.Client {
	return s3.New(s3.Options{
		BaseEndpoint: &s.Endpoint, UsePathStyle: true, Region: Region, HTTPClient: s.http,
		Credentials: credentials.NewStaticCredentialsProvider(role.AccessKeyID, role.SecretAccessKey, ""),
		Retryer:     aws.NopRetryer{},
	})
}

func docker(t testing.TB, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).Output()
	if err != nil {
		t.Fatalf("docker %s: %v", args[0], err)
	}
	return strings.TrimSpace(string(out))
}

func (s *Server) Logs(t testing.TB) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", "logs", s.container).CombinedOutput()
	if err != nil {
		t.Fatalf("SeaweedFS logs: %v", err)
	}
	logs := string(out)
	if !strings.Contains(logs, "TLS handshake error") {
		t.Fatal("SeaweedFS log missing the rejected TLS handshake")
	}
	return logs
}

func (s *Server) writeConfig(t testing.TB, dir string) {
	t.Helper()
	identity := func(name string, role *aws.Credentials) map[string]any {
		role.AccessKeyID, role.SecretAccessKey = rand.Text(), rand.Text()
		entry := map[string]any{
			"name":        name,
			"credentials": []map[string]string{{"accessKey": role.AccessKeyID, "secretKey": role.SecretAccessKey}},
		}
		if name == "operator" {
			entry["actions"] = []string{"Admin"}
		} else {
			entry["policyNames"] = []string{name}
		}
		return entry
	}
	policy := func(name string, actions ...string) map[string]string {
		doc, err := json.Marshal(map[string]any{
			"Version": "2012-10-17", "Statement": []map[string]any{{
				"Effect": "Allow", "Action": actions, "Resource": []string{"arn:aws:s3:::" + Bucket, "arn:aws:s3:::" + Bucket + "/attachments/*"},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return map[string]string{"name": name, "content": string(doc)}
	}
	data, err := json.Marshal(map[string]any{
		"identities": []map[string]any{identity("operator", &s.Operator), identity("api", &s.API), identity("worker", &s.Worker)},
		"policies": []map[string]string{
			policy("api", "s3:GetBucketVersioning", "s3:PutObject", "s3:GetObjectVersion"),
			policy("worker", "s3:ListBucketVersions", "s3:DeleteObjectVersion", "s3:GetObjectVersion"),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "s3.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
}
