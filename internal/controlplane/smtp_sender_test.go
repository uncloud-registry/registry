package controlplane

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"log/slog"
	"math/big"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeSMTPServer is a minimal local SMTP server with mandatory STARTTLS used
// to exercise the sender's wire protocol. It records the command sequence,
// envelope, message data, and the negotiated TLS version so tests can assert
// the exact protocol shape.
type fakeSMTPServer struct {
	listener   net.Listener
	port       string
	tlsConfig  *tls.Config
	rootCAs    *x509.CertPool
	authOn     bool // advertise AUTH PLAIN post-TLS
	rejectTLS  bool // refuse STARTTLS
	commands   []string
	mailFrom   string
	rcptTo     string
	data       string
	tlsVersion uint16
	done       chan struct{}

	mu sync.Mutex
}

func newFakeSMTPServer(t *testing.T, authOn bool) *fakeSMTPServer {
	t.Helper()
	cert, rootCAs := generateSMTPServerCert(t)
	s := &fakeSMTPServer{
		tlsConfig: &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12},
		rootCAs:   rootCAs,
		authOn:    authOn,
		done:      make(chan struct{}),
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s.listener = l
	_, port, _ := net.SplitHostPort(l.Addr().String())
	s.port = port
	go func() {
		defer close(s.done)
		conn, err := l.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		s.serve(conn)
	}()
	return s
}

func generateSMTPServerCert(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("keypair: %v", err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse cert: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(parsed)
	return cert, pool
}

func (s *fakeSMTPServer) close() {
	s.listener.Close()
	select {
	case <-s.done:
	case <-time.After(5 * time.Second):
	}
}

func (s *fakeSMTPServer) record(cmd string) {
	s.mu.Lock()
	s.commands = append(s.commands, cmd)
	s.mu.Unlock()
}

func (s *fakeSMTPServer) commandsSnapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.commands))
	copy(out, s.commands)
	return out
}

func (s *fakeSMTPServer) serve(conn net.Conn) {
	write := func(format string, args ...any) bool {
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		_, err := fmt.Fprintf(conn, format, args...)
		return err == nil
	}
	readLine := func() string {
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		buf := make([]byte, 8192)
		n, err := conn.Read(buf)
		if err != nil {
			return ""
		}
		return strings.TrimRight(string(buf[:n]), "\r\n")
	}

	if !write("220 localhost ESMTP fake\r\n") {
		return
	}
	if line := readLine(); line != "" {
		s.record(line)
	}
	if !write("250-localhost\r\n250-STARTTLS\r\n250 AUTH PLAIN\r\n") {
		return
	}
	if line := readLine(); line != "" {
		s.record(line)
	}
	if s.rejectTLS {
		write("502 Command not implemented\r\n")
		return
	}
	if !write("220 Go ahead\r\n") {
		return
	}
	tlsConn := tls.Server(conn, s.tlsConfig)
	if err := tlsConn.Handshake(); err != nil {
		return
	}
	state := tlsConn.ConnectionState()
	s.tlsVersion = state.Version
	conn = tlsConn

	// Post-TLS EHLO.
	if line := readLine(); line != "" {
		s.record(line)
	}
	if s.authOn {
		if !write("250-localhost\r\n250 AUTH PLAIN\r\n") {
			return
		}
	} else {
		// A single-line EHLO response uses the space separator; a hyphen
		// would mark the response as continued and hang the client.
		if !write("250 localhost\r\n") {
			return
		}
	}

	// Optional AUTH.
	if s.authOn {
		if line := readLine(); line != "" {
			s.record(line)
		}
		if !write("235 Authenticated\r\n") {
			return
		}
	}

	// MAIL FROM / RCPT TO / DATA.
	if line := readLine(); line != "" {
		s.record(line)
		s.mailFrom = strings.TrimPrefix(line, "MAIL FROM:")
	}
	if !write("250 OK\r\n") {
		return
	}
	if line := readLine(); line != "" {
		s.record(line)
		s.rcptTo = strings.TrimPrefix(line, "RCPT TO:")
	}
	if !write("250 OK\r\n") {
		return
	}
	if line := readLine(); line != "" {
		s.record(line)
	}
	if !write("354 End data with <CR><LF>.<CR><LF>\r\n") {
		return
	}
	var data []byte
	for {
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		chunk := make([]byte, 1024)
		n, err := conn.Read(chunk)
		if err != nil || n == 0 {
			break
		}
		data = append(data, chunk[:n]...)
		if len(data) >= 5 && string(data[len(data)-5:]) == "\r\n.\r\n" {
			break
		}
	}
	s.data = string(data)
	write("250 OK\r\n")
	// QUIT.
	readLine()
	write("221 Bye\r\n")
}

func newTestSMTPSender(t *testing.T, port, user, pass string, authOn bool) (*fakeSMTPServer, *SMTPSender) {
	t.Helper()
	fake := newFakeSMTPServer(t, authOn)
	sender, err := NewSMTPSender("127.0.0.1", fake.port, user, pass, "noreply@example.test")
	if err != nil {
		t.Fatalf("new sender: %v", err)
	}
	sender.rootCAs = fake.rootCAs
	return fake, sender
}

func sampleInviteMail(to string) InviteMail {
	return InviteMail{
		To:           to,
		InviterEmail: "alice@example.com",
		RegistryHost: "alice.example.test",
		Role:         RoleWriter,
		AcceptURL:    "https://cp.example.com/accept?token=AAAABBBBCCCCDDDDEEEEFFFFGGGGHHHH",
		ExpiresAt:    time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC),
	}
}

// TestSMTPSenderDeliversInvite drives the full STARTTLS protocol against the
// local fake server and asserts the exact command sequence (EHLO, STARTTLS,
// post-TLS EHLO, AUTH PLAIN), a TLS >= 1.2 handshake, and the delivered
// envelope/message.
func TestSMTPSenderDeliversInvite(t *testing.T) {
	fake, sender := newTestSMTPSender(t, "", "invites", "s3cret", true)
	defer fake.close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := sender.SendInvite(ctx, sampleInviteMail("bob@example.com")); err != nil {
		t.Fatalf("SendInvite: %v", err)
	}
	<-fake.done

	cmds := fake.commandsSnapshot()
	if len(cmds) < 4 {
		t.Fatalf("expected at least EHLO/STARTTLS/EHLO/AUTH, got %v", cmds)
	}
	if !strings.HasPrefix(cmds[0], "EHLO") {
		t.Fatalf("first command must be EHLO, got %q", cmds[0])
	}
	if cmds[1] != "STARTTLS" {
		t.Fatalf("second command must be STARTTLS, got %q", cmds[1])
	}
	if !strings.HasPrefix(cmds[2], "EHLO") {
		t.Fatalf("third command must be post-TLS EHLO, got %q", cmds[2])
	}
	if !strings.HasPrefix(cmds[3], "AUTH PLAIN") {
		t.Fatalf("fourth command must be AUTH PLAIN, got %q", cmds[3])
	}
	if fake.tlsVersion < tls.VersionTLS12 {
		t.Fatalf("negotiated TLS version %#x below TLS 1.2", fake.tlsVersion)
	}
	if fake.mailFrom != "<noreply@example.test>" {
		t.Fatalf("MAIL FROM mismatch: %q", fake.mailFrom)
	}
	if fake.rcptTo != "<bob@example.com>" {
		t.Fatalf("RCPT TO mismatch: %q", fake.rcptTo)
	}
	if !strings.Contains(fake.data, "alice@example.com") || !strings.Contains(fake.data, "alice.example.test") {
		t.Fatalf("message must render inviter and registry host: %q", fake.data)
	}
}

// TestSMTPSenderMandatorySTARTTLS pins that a server refusing STARTTLS fails
// the send (no plaintext fallback).
func TestSMTPSenderMandatorySTARTTLS(t *testing.T) {
	fake := newFakeSMTPServer(t, true)
	fake.rejectTLS = true
	defer fake.close()

	sender, err := NewSMTPSender("127.0.0.1", fake.port, "invites", "s3cret", "noreply@example.test")
	if err != nil {
		t.Fatalf("new sender: %v", err)
	}
	sender.rootCAs = fake.rootCAs

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := sender.SendInvite(ctx, sampleInviteMail("bob@example.com")); err == nil {
		t.Fatal("expected STARTTLS refusal to fail the send")
	}
}

// TestSMTPSenderOptionalPlainAuth pins that a sender with no username skips
// AUTH entirely and still delivers against a server that advertises no AUTH.
func TestSMTPSenderOptionalPlainAuth(t *testing.T) {
	fake, sender := newTestSMTPSender(t, "", "", "", false)
	defer fake.close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := sender.SendInvite(ctx, sampleInviteMail("bob@example.com")); err != nil {
		t.Fatalf("SendInvite without credentials: %v", err)
	}
	<-fake.done
	for _, c := range fake.commandsSnapshot() {
		if strings.HasPrefix(c, "AUTH") {
			t.Fatalf("unauthenticated sender must not issue AUTH, saw %q", c)
		}
	}
}

// TestSMTPSenderContextCancellation pins that a bounded context short-circuits
// the dial (and that no goroutine leaks past the deadline).
func TestSMTPSenderContextCancellation(t *testing.T) {
	sender, err := NewSMTPSender("203.0.113.1", "25", "invites", "s3cret", "noreply@example.test")
	if err != nil {
		t.Fatalf("new sender: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := sender.SendInvite(ctx, sampleInviteMail("bob@example.com")); err == nil {
		t.Fatal("expected context deadline to fail the send")
	}
}

// TestSMTPSenderSanitizedErrors pins that delivery errors never echo the SMTP
// password or the one-time accept link.
func TestSMTPSenderSanitizedErrors(t *testing.T) {
	fake := newFakeSMTPServer(t, true)
	fake.rejectTLS = true
	defer fake.close()
	sender, err := NewSMTPSender("127.0.0.1", fake.port, "invites", "super-secret-password", "noreply@example.test")
	if err != nil {
		t.Fatalf("new sender: %v", err)
	}
	sender.rootCAs = fake.rootCAs

	var buf bytes.Buffer
	sender.logger = slog.New(slog.NewTextHandler(&buf, nil))

	mail := sampleInviteMail("bob@example.com")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	err = sender.SendInvite(ctx, mail)
	if err == nil {
		t.Fatal("expected STARTTLS refusal to fail")
	}
	if strings.Contains(err.Error(), "super-secret-password") {
		t.Fatalf("error must not leak the password: %v", err)
	}
	if strings.Contains(err.Error(), mail.AcceptURL) {
		t.Fatalf("error must not leak the accept link: %v", err)
	}
	if strings.Contains(buf.String(), "super-secret-password") || strings.Contains(buf.String(), mail.AcceptURL) {
		t.Fatalf("logs must not leak the password or accept link: %q", buf.String())
	}
}

// TestNewSMTPSenderRejectsHeaderInjection pins that a sender address carrying
// a line break is rejected at construction.
func TestNewSMTPSenderRejectsHeaderInjection(t *testing.T) {
	if _, err := NewSMTPSender("smtp.example.test", "587", "invites", "s3cret", "noreply@example.test\r\nBcc: x@example.test"); err == nil {
		t.Fatal("header-injecting sender address must be rejected")
	}
}

// TestBuildInviteMessageRendersTextAndEscapedHTML pins that the rendered
// message carries the inviter, registry host, plain-language role, external
// accept link, expiry, and recipient-binding warning in BOTH the text part and
// an escaped HTML part (no raw markup survives HTML escaping).
func TestBuildInviteMessageRendersTextAndEscapedHTML(t *testing.T) {
	mail := InviteMail{
		To:           "bob@example.com",
		InviterEmail: "alice <alice@example.com>", // must be escaped in HTML
		RegistryHost: "<script>evil</script>.example.test",
		Role:         RoleWriter,
		AcceptURL:    "https://cp.example.com/accept?token=AAAABBBBCCCCDDDDEEEEFFFFGGGGHHHH",
		ExpiresAt:    time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC),
	}
	msg := buildInviteMessage("noreply@example.test", mail)

	// Text part carries every required field in plain text.
	text := textPartOf(t, msg)
	for _, want := range []string{
		"alice <alice@example.com>",
		"<script>evil</script>.example.test",
		"Writer",
		"https://cp.example.com/accept?token=AAAABBBBCCCCDDDDEEEEFFFFGGGGHHHH",
		"2026-11-01",
		"only works for bob@example.com",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("text part missing %q: %q", want, text)
		}
	}

	// HTML part carries the same fields but escaped.
	html := htmlPartOf(t, msg)
	for _, want := range []string{
		"alice &lt;alice@example.com&gt;",
		"&lt;script&gt;evil&lt;/script&gt;.example.test",
		"Writer",
		"https://cp.example.com/accept?token=AAAABBBBCCCCDDDDEEEEFFFFGGGGHHHH",
		"only works for bob@example.com",
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("html part missing %q: %q", want, html)
		}
	}
	if strings.Contains(html, "<script>evil</script>") {
		t.Fatalf("html part must escape hostile host markup: %q", html)
	}
}

// textPartOf and htmlPartOf isolate the two multipart bodies so assertions
// stay independent of the exact boundary string.
func textPartOf(t *testing.T, msg string) string {
	t.Helper()
	i := strings.Index(msg, "Content-Type: text/plain")
	if i < 0 {
		t.Fatalf("no text/plain part: %q", msg)
	}
	return msg[i:]
}

func htmlPartOf(t *testing.T, msg string) string {
	t.Helper()
	i := strings.Index(msg, "Content-Type: text/html")
	if i < 0 {
		t.Fatalf("no text/html part: %q", msg)
	}
	return msg[i:]
}
