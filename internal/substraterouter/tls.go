package substraterouter

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"

	"google.golang.org/grpc/credentials"
)

// TLSFiles are the certificate files of the router. They are read on every handshake, because the
// certificates Substrate issues to pods rotate daily.
type TLSFiles struct {
	// ServerBundle holds the key and certificate chain served to the egress gateway.
	ServerBundle string
	// ServerCA signs the serving certificates of the backends.
	ServerCA string
	// ClientBundle holds the key and certificate chain presented to the backends.
	ClientBundle string
	// ClientCA signs the egress gateway's client certificate.
	ClientCA string
}

// Check reads every file once, so a wrong path fails at startup instead of on the first call.
func (f TLSFiles) Check() error {
	for _, path := range []string{f.ServerBundle, f.ClientBundle} {
		if _, err := loadBundle(path); err != nil {
			return err
		}
	}
	for _, path := range []string{f.ServerCA, f.ClientCA} {
		if _, err := loadPool(path); err != nil {
			return err
		}
	}
	return nil
}

// ServerCredentials accept only a client certificate that names callerID.
func (f TLSFiles) ServerCredentials(callerID string) credentials.TransportCredentials {
	return credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS13,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			cert, err := loadBundle(f.ServerBundle)
			if err != nil {
				return nil, err
			}
			pool, err := loadPool(f.ClientCA)
			if err != nil {
				return nil, err
			}
			return &tls.Config{
				MinVersion:   tls.VersionTLS13,
				NextProtos:   []string{"h2"},
				Certificates: []tls.Certificate{*cert},
				ClientAuth:   tls.RequireAndVerifyClientCert,
				ClientCAs:    pool,
				// A resumed session would skip a CA that was removed since.
				SessionTicketsDisabled: true,
				VerifyConnection: func(state tls.ConnectionState) error {
					if len(state.PeerCertificates) == 0 {
						return errors.New("no client certificate presented")
					}
					for _, uri := range state.PeerCertificates[0].URIs {
						if uri.String() == callerID {
							return nil
						}
					}
					return fmt.Errorf("client certificate does not name %s", callerID)
				},
			}, nil
		},
	})
}

// ClientCredentials verify that the backend's certificate names the Service that was dialed.
func (f TLSFiles) ClientCredentials() credentials.TransportCredentials {
	return credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS13,
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return loadBundle(f.ClientBundle)
		},
		// VerifyConnection does the same chain and name check, with the CA file as it is now:
		// RootCAs can't be reloaded.
		InsecureSkipVerify: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			pool, err := loadPool(f.ServerCA)
			if err != nil {
				return err
			}
			if state.ServerName == "" || len(state.PeerCertificates) == 0 {
				return errors.New("the backend's identity can't be verified")
			}
			intermediates := x509.NewCertPool()
			for _, cert := range state.PeerCertificates[1:] {
				intermediates.AddCert(cert)
			}
			_, err = state.PeerCertificates[0].Verify(x509.VerifyOptions{
				DNSName:       state.ServerName,
				Roots:         pool,
				Intermediates: intermediates,
			})
			return err
		},
	})
}

func loadBundle(path string) (*tls.Certificate, error) {
	cert, err := tls.LoadX509KeyPair(path, path)
	if err != nil {
		return nil, fmt.Errorf("load credential bundle %q: %w", path, err)
	}
	return &cert, nil
}

func loadPool(path string) (*x509.CertPool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("load CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("load CA: %s holds no certificate", path)
	}
	return pool, nil
}
