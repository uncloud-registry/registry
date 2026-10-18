package controlplane

import "testing"

// TestCapabilitiesForRole pins the exact capability matrix: admin all five,
// maintainer pull/push/create-repo, writer pull/push, reader pull, and every
// unknown/legacy role fails closed with zero capabilities.
func TestCapabilitiesForRole(t *testing.T) {
	cases := []struct {
		role string
		want Capabilities
		ok   bool
	}{
		{RoleAdmin, Capabilities{CanPull: true, CanPush: true, CanCreateRepo: true, CanManageMembers: true, CanTopUp: true}, true},
		{RoleMaintainer, Capabilities{CanPull: true, CanPush: true, CanCreateRepo: true}, true},
		{RoleWriter, Capabilities{CanPull: true, CanPush: true}, true},
		{RoleReader, Capabilities{CanPull: true}, true},
		{"owner", Capabilities{}, false},
		{"member", Capabilities{}, false},
		{"", Capabilities{}, false},
		{"ADMIN", Capabilities{}, false},
		{"root", Capabilities{}, false},
	}
	for _, tc := range cases {
		got, ok := CapabilitiesForRole(tc.role)
		if ok != tc.ok {
			t.Fatalf("CapabilitiesForRole(%q) ok = %v, want %v", tc.role, ok, tc.ok)
		}
		if got != tc.want {
			t.Fatalf("CapabilitiesForRole(%q) = %+v, want %+v", tc.role, got, tc.want)
		}
	}
}

// TestLegacyFlagProjectionForRole pins the exact role->legacy-flag projection
// the schema enforces.
func TestLegacyFlagProjectionForRole(t *testing.T) {
	for _, role := range []string{RoleAdmin, RoleMaintainer, RoleWriter} {
		pull, push, ok := legacyFlagProjectionForRole(role)
		if !ok || !pull || !push {
			t.Fatalf("role %q projection = (%v,%v,%v), want (true,true,true)", role, pull, push, ok)
		}
	}
	if pull, push, ok := legacyFlagProjectionForRole(RoleReader); !ok || !pull || push {
		t.Fatalf("reader projection = (%v,%v,%v), want (true,false,true)", pull, push, ok)
	}
	if _, _, ok := legacyFlagProjectionForRole("member"); ok {
		t.Fatal("legacy member must not have a canonical projection")
	}
}

// TestCanonicalRoleForWrite pins the store write-boundary projection.
func TestCanonicalRoleForWrite(t *testing.T) {
	cases := []struct {
		in                            string
		canPull, canPush              bool
		wantRole                      string
		wantPull, wantPush, wantValid bool
	}{
		{"owner", true, true, RoleAdmin, true, true, true},
		{"admin", true, false, RoleAdmin, true, true, true},
		{"writer", false, false, RoleWriter, true, true, true},
		{"reader", true, true, RoleReader, true, false, true},
		{"maintainer", true, true, RoleMaintainer, true, true, true},
		{"member", true, true, RoleWriter, true, true, true},
		{"member", true, false, RoleReader, true, false, true},
		{"member", false, true, RoleWriter, true, true, true},
		{"bogus", false, false, "", false, false, false},
		{"member", false, false, "", false, false, false},
	}
	for _, tc := range cases {
		role, pull, push, ok := canonicalRoleForWrite(tc.in, tc.canPull, tc.canPush)
		if ok != tc.wantValid || role != tc.wantRole || pull != tc.wantPull || push != tc.wantPush {
			t.Fatalf("canonicalRoleForWrite(%q,%v,%v) = (%q,%v,%v,%v), want (%q,%v,%v,%v)",
				tc.in, tc.canPull, tc.canPush, role, pull, push, ok, tc.wantRole, tc.wantPull, tc.wantPush, tc.wantValid)
		}
	}
}
