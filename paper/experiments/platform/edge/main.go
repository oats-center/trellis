// A streaming HTTP/1.1 or gRPC edge for the loopback benchmark. Only endpoint TLS
// credentials are used here. The origin verifies the caller's request proof.
package main

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
)

func main() {
	grpc := len(os.Args) == 4 && os.Args[3] == "grpc"
	if len(os.Args) != 3 && !grpc {
		log.Fatal("expected TLS directory and origin URL")
	}
	dir := os.Args[1]
	target, err := url.Parse(os.Args[2])
	if err != nil || target.Scheme != "https" || target.Hostname() != "127.0.0.1" {
		log.Fatal("expected a loopback HTTPS origin")
	}
	ca, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		log.Fatal("invalid benchmark CA")
	}
	client, err := tls.LoadX509KeyPair(filepath.Join(dir, "client.pem"), filepath.Join(dir, "client.key"))
	if err != nil {
		log.Fatal(err)
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(!grpc)
	protocols.SetHTTP2(grpc)
	upstream := &tls.Config{RootCAs: roots, Certificates: []tls.Certificate{client}}
	if grpc {
		upstream.ServerName = "localhost"
	}
	proxy := &httputil.ReverseProxy{
		Rewrite: func(r *httputil.ProxyRequest) { r.SetURL(target) },
		Transport: &http.Transport{
			Protocols:          protocols,
			DisableCompression: true,
			TLSClientConfig:    upstream,
		},
	}
	server := &http.Server{
		Protocols: protocols,
		Handler:   proxy,
		TLSConfig: &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots},
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	if grpc {
		// Flush streaming replies as they arrive. Trailers carry the gRPC status.
		proxy.FlushInterval = -1
		fmt.Println(listener.Addr().(*net.TCPAddr).Port)
	} else {
		fmt.Println("https://" + listener.Addr().String())
	}
	log.Fatal(server.ServeTLS(listener, filepath.Join(dir, "server.pem"), filepath.Join(dir, "server.key")))
}
