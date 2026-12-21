package controller

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
)

// DefaultMaxUploadBytes bounds one UploadEvidence message. gRPC's own default
// is 4 MiB, which a long run's histograms and samples easily exceed.
const DefaultMaxUploadBytes = 256 << 20

// ServerTLSFiles names the PEM files of a controller's TLS config.
type ServerTLSFiles struct {
	// Cert and Key are the controller's certificate and private key; both
	// are required.
	Cert, Key string
	// ClientCA, when set, requires workers to present a certificate that
	// chains to it (mutual TLS).
	ClientCA string
}

// ServerTLS loads the controller's certificate. With f.ClientCA set, workers
// must present a certificate that chains to it (mutual TLS); bearer tokens
// are still checked on top.
func ServerTLS(f ServerTLSFiles) (*tls.Config, error) {
	if f.Cert == "" || f.Key == "" {
		return nil, errors.New("controller: TLS needs both a certificate and a key")
	}
	cert, err := tls.LoadX509KeyPair(f.Cert, f.Key)
	if err != nil {
		return nil, fmt.Errorf("controller: load TLS key pair: %w", err)
	}
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	if f.ClientCA != "" {
		pool, err := loadPool(f.ClientCA)
		if err != nil {
			return nil, err
		}
		cfg.ClientCAs = pool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	}
	return cfg, nil
}

// ClientTLSFiles names the files and server name of a client's TLS config.
type ClientTLSFiles struct {
	// CA pins the controller's CA; empty uses the system roots.
	CA string
	// Cert and Key, when both set, are the client certificate for mutual
	// TLS. Setting only one is an error.
	Cert, Key string
	// ServerName overrides the name checked against the controller's
	// certificate.
	ServerName string
}

// ClientTLS builds a worker's or admin client's TLS config from f.
func ClientTLS(f ClientTLSFiles) (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: f.ServerName}
	if f.CA != "" {
		pool, err := loadPool(f.CA)
		if err != nil {
			return nil, err
		}
		cfg.RootCAs = pool
	}
	switch {
	case f.Cert != "" && f.Key != "":
		cert, err := tls.LoadX509KeyPair(f.Cert, f.Key)
		if err != nil {
			return nil, fmt.Errorf("controller: load client key pair: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	case f.Cert != "" || f.Key != "":
		return nil, errors.New("controller: a client certificate needs both --tls-cert and --tls-key")
	}
	return cfg, nil
}

func loadPool(path string) (*x509.CertPool, error) {
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("controller: read CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("controller: %s holds no PEM certificates", path)
	}
	return pool, nil
}
