package startguard

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/OT-CONTAINER-KIT/redis-operator/internal/service/redis"
	"github.com/OT-CONTAINER-KIT/redis-operator/internal/util/cryptutil"
	"github.com/Showmax/go-fqdn"
)

// The environment that the operator gives to a pod with the start guard, beside the one every pod has.
const (
	EnvSize             = "START_GUARD_SIZE"
	EnvSentinelService  = "START_GUARD_SENTINEL_SERVICE"
	EnvSentinelPort     = "START_GUARD_SENTINEL_PORT"
	EnvSentinelGroup    = "START_GUARD_SENTINEL_GROUP"
	EnvSentinelPassword = "START_GUARD_SENTINEL_PASSWORD" //nolint:gosec // the name of a variable
	EnvSentinelTLS      = "START_GUARD_SENTINEL_TLS"
	EnvDownAfter        = "START_GUARD_DOWN_AFTER_MS"
	EnvFailoverTimeout  = "START_GUARD_FAILOVER_TIMEOUT_MS"
)

// SetFromEnv returns what this pod knows about its set.
func SetFromEnv() (*Set, error) {
	name, err := fqdn.FqdnHostname()
	if err != nil {
		return nil, fmt.Errorf("find the name of this pod: %w", err)
	}
	set, err := setOf(name, os.Getenv)
	if err != nil {
		return nil, err
	}
	secure, err := tlsFromEnv(os.Getenv)
	if err != nil {
		return nil, err
	}
	set.Redis.TLSConfig = secure
	if os.Getenv(EnvSentinelTLS) == "true" {
		set.Sentinel.TLSConfig = secure
	}
	return set, nil
}

func setOf(name string, env func(string) string) (*Set, error) {
	pod, domain, found := strings.Cut(strings.TrimSuffix(name, "."), ".")
	cut := strings.LastIndex(pod, "-")
	if !found || cut < 1 {
		return nil, fmt.Errorf("%q is not the full name of a pod of a set", name)
	}
	number, err := strconv.Atoi(pod[cut+1:])
	if err != nil {
		return nil, fmt.Errorf("%q has no number: %w", pod, err)
	}
	size, err := strconv.Atoi(env(EnvSize))
	if err != nil || size < 2 {
		return nil, fmt.Errorf("%s is %q, wanted 2 or more", EnvSize, env(EnvSize))
	}
	if env(EnvSentinelService) == "" || env(EnvSentinelGroup) == "" {
		return nil, errors.New("the Sentinel service or group is not given")
	}
	return &Set{
		Base: pod[:cut], Number: number, Size: max(size, number+1), Domain: domain,
		Redis:    redis.ConnectionInfo{Port: orElse(env("REDIS_PORT"), "6379"), Password: trimmed(env("REDIS_PASSWORD"))},
		Sentinel: redis.ConnectionInfo{Port: orElse(env(EnvSentinelPort), "26379"), Password: trimmed(env(EnvSentinelPassword))},
		Service:  env(EnvSentinelService), Group: env(EnvSentinelGroup),
		Client: redis.NewClient(), Resolve: net.DefaultResolver.LookupHost,
		Confirm: eachFamily(&net.Resolver{PreferGo: true, StrictErrors: true}),
	}, nil
}

func orElse(value, other string) string {
	if value == "" {
		return other
	}
	return value
}

// trimmed is the password as the server has it: secrets often end with a line break.
func trimmed(password string) string { return strings.TrimSpace(password) }

// Millis reads a setting in milliseconds.
func Millis(value string, other time.Duration) time.Duration {
	n, err := strconv.Atoi(value)
	if err != nil || n <= 0 {
		return other
	}
	return time.Duration(n) * time.Millisecond
}

// tlsFromEnv returns nil without TLS. Like the operator it checks the chain and not the name: the certificates of a
// set often do not have the names of its pods.
func tlsFromEnv(env func(string) string) (*tls.Config, error) {
	if env("TLS_MODE") != "true" {
		return nil, nil
	}
	pair, err := tls.LoadX509KeyPair(env("REDIS_TLS_CERT"), env("REDIS_TLS_CERT_KEY"))
	if err != nil {
		return nil, fmt.Errorf("load the certificate: %w", err)
	}
	var roots *x509.CertPool
	if file := env("REDIS_TLS_CA_CERT"); file != "" {
		pem, err := os.ReadFile(file)
		if err != nil {
			return nil, fmt.Errorf("read the CA: %w", err)
		}
		roots = x509.NewCertPool()
		if !roots.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("no certificate in %s", file)
		}
	}
	return &tls.Config{
		Certificates:       []tls.Certificate{pair},
		RootCAs:            roots,
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true, //nolint:gosec // the chain is checked below, only the name is not
		VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) error {
			_, _, err := cryptutil.VerifyCertificateExceptServerName(raw, &tls.Config{RootCAs: roots})
			return err
		},
	}, nil
}

// HelperFromEnv returns the helper of this pod.
func HelperFromEnv(ctx context.Context) (*Helper, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	set, err := SetFromEnv()
	if err != nil {
		return nil, err
	}
	return NewHelper(set, Millis(os.Getenv(EnvDownAfter), 5*time.Second), Millis(os.Getenv(EnvFailoverTimeout), 30*time.Second)), nil
}
