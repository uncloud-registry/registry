package controlplane

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"html"
	"log/slog"
	"net"
	"net/smtp"
	"strings"
	"time"
)

// SMTPSender delivers invite emails with mandatory STARTTLS, TLS 1.2 minimum,
// optional PlainAuth (issued only when a username is configured), and
// context-bounded dialing and writes. It never logs the SMTP password or the
// one-time accept link, and it does not use net/smtp.SendMail.
type SMTPSender struct {
	host     string
	port     string
	username string
	password string
	from     string
	logger   *slog.Logger
	rootCAs  *x509.CertPool // test-only override for a local fake server's CA
}

// NewSMTPSender constructs a sender from already-validated SMTP configuration.
// The password is resolved from SMTP_PASS or SMTP_PASS_FILE by the caller
// before this constructor is invoked. host, username, and from are validated
// for SMTP header-injection safety here, before any dialing.
func NewSMTPSender(host, port, username, password, from string) (*SMTPSender, error) {
	if host == "" {
		return nil, errors.New("SMTP host is empty")
	}
	if strings.ContainsAny(host+username, "\r\n") {
		return nil, errors.New("SMTP host or username contains a line break")
	}
	if !isPlainEmailAddress(from) {
		return nil, errors.New("SMTP from must be a plain email address")
	}
	return &SMTPSender{
		host:     host,
		port:     port,
		username: username,
		password: password,
		from:     from,
		logger:   slog.Default(),
	}, nil
}

// isPlainEmailAddress is a local header-injection guard for the envelope
// sender. The authoritative validation is config.IsPlainEmailAddress (via
// net/mail); this lighter check is a second line of defense at construction.
func isPlainEmailAddress(value string) bool {
	if strings.ContainsAny(value, "\r\n") {
		return false
	}
	return value != "" && !strings.ContainsAny(value, "<>") && strings.Count(value, "@") == 1
}

// SendInvite delivers one invite email over SMTP with mandatory STARTTLS.
func (s *SMTPSender) SendInvite(ctx context.Context, mail InviteMail) error {
	addr := net.JoinHostPort(s.host, s.port)
	dialer := &net.Dialer{Timeout: 30 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("smtp dial %s: %w", addr, err)
	}
	defer conn.Close()
	stopCancellationDeadline := context.AfterFunc(ctx, func() {
		_ = conn.SetDeadline(time.Now())
	})
	defer stopCancellationDeadline()
	deadline := time.Now().Add(30 * time.Second)
	if contextDeadline, ok := ctx.Deadline(); ok && contextDeadline.Before(deadline) {
		deadline = contextDeadline
	}
	if err := conn.SetDeadline(deadline); err != nil {
		return fmt.Errorf("smtp set deadline: %w", err)
	}

	client, err := smtp.NewClient(conn, s.host)
	if err != nil {
		return fmt.Errorf("smtp client hello %s: %w", s.host, err)
	}
	defer func() {
		if err := client.Quit(); err != nil {
			s.logger.Warn("smtp quit", "error", err)
		}
	}()

	// Mandatory STARTTLS with TLS 1.2 minimum. No plaintext fallback exists.
	tlsConfig := &tls.Config{
		ServerName: s.host,
		MinVersion: tls.VersionTLS12,
		RootCAs:    s.rootCAs,
	}
	if err := client.StartTLS(tlsConfig); err != nil {
		return fmt.Errorf("smtp starttls %s: %w", s.host, err)
	}

	// Optional PlainAuth: only when a username is configured (an unauthenticated
	// relay path remains supported).
	if s.username != "" {
		auth := smtp.PlainAuth("", s.username, s.password, s.host)
		if err := client.Auth(auth); err != nil {
			return fmt.Errorf("smtp auth: %w", err)
		}
	}

	if err := client.Mail(s.from); err != nil {
		return fmt.Errorf("smtp mail from: %w", err)
	}
	if err := client.Rcpt(mail.To); err != nil {
		return fmt.Errorf("smtp rcpt to: %w", err)
	}
	wc, err := client.Data()
	if err != nil {
		return fmt.Errorf("smtp data: %w", err)
	}
	_, err = wc.Write([]byte(buildInviteMessage(s.from, mail)))
	if closeErr := wc.Close(); closeErr != nil && err == nil {
		err = closeErr
	}
	if err != nil {
		return fmt.Errorf("smtp write: %w", err)
	}
	return nil
}

// buildInviteMessage renders the full RFC 5322 message as multipart/alternative
// (text/plain and text/html). The text part is plain; the HTML part escapes
// every interpolated value (inviter, host, role label, accept link, expiry,
// recipient) so no header or markup injection can survive.
func buildInviteMessage(from string, mail InviteMail) string {
	boundary := "uncloud-invite"
	subject := "You're invited to " + mail.RegistryHost
	var b strings.Builder
	b.WriteString("From: " + from + "\r\n")
	b.WriteString("To: " + mail.To + "\r\n")
	b.WriteString("Subject: " + subject + "\r\n")
	b.WriteString("MIME-Version: 1.0\r\n")
	b.WriteString("Content-Type: multipart/alternative; boundary=\"" + boundary + "\"\r\n")
	b.WriteString("\r\n")
	b.WriteString("--" + boundary + "\r\n")
	b.WriteString("Content-Type: text/plain; charset=UTF-8\r\n\r\n")
	b.WriteString(renderInviteText(mail))
	b.WriteString("\r\n--" + boundary + "\r\n")
	b.WriteString("Content-Type: text/html; charset=UTF-8\r\n\r\n")
	b.WriteString(renderInviteHTML(mail))
	b.WriteString("\r\n--" + boundary + "--\r\n")
	return b.String()
}

// renderInviteText renders the plain-text invite body: inviter, registry host,
// plain-language role, the external accept link, expiry, and the
// recipient-binding warning.
func renderInviteText(mail InviteMail) string {
	return fmt.Sprintf(`Hello,

%s invited you to join the registry %s as %s.

Open registry: %s

This invitation expires on %s.

This link only works for %s.
`,
		mail.InviterEmail,
		mail.RegistryHost,
		roleLabel(mail.Role),
		mail.AcceptURL,
		mail.ExpiresAt.UTC().Format(time.RFC3339),
		mail.To,
	)
}

// renderInviteHTML renders the same content as an escaped HTML fragment: every
// interpolated value goes through html.EscapeString so hostile addresses can
// never inject markup into the email.
func renderInviteHTML(mail InviteMail) string {
	return fmt.Sprintf(`<p>Hello,</p>
<p>%s invited you to join the registry <strong>%s</strong> as %s.</p>
<p><a href="%s">Open registry</a></p>
<p>This invitation expires on %s.</p>
<p>This link only works for %s.</p>`,
		html.EscapeString(mail.InviterEmail),
		html.EscapeString(mail.RegistryHost),
		html.EscapeString(roleLabel(mail.Role)),
		html.EscapeString(mail.AcceptURL),
		html.EscapeString(mail.ExpiresAt.UTC().Format(time.RFC3339)),
		html.EscapeString(mail.To),
	)
}
