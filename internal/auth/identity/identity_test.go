package identity

import (
	"net/http/httptest"
	"strings"
	"testing"
)

func TestOnlyASameSitePathSurvivesAsAReturnTarget(t *testing.T) {
	handlers := Handlers{}
	for _, testCase := range []struct {
		asked    string
		accepted bool
	}{
		{"", true}, {"/investigations/1", true}, {"/investigations?status=open", true},
		{"https://evil.example.com/", false}, {"//evil.example.com/", false},
		{"/\\evil.example.com", false}, {"evil.example.com", false},
		{"javascript:alert(1)", false},
	} {
		recorder := httptest.NewRecorder()
		_, accepted := handlers.returnTarget(recorder, testCase.asked)
		if accepted != testCase.accepted {
			t.Errorf("returnTo=%q accepted=%v, want %v", testCase.asked, accepted, testCase.accepted)
		}
	}
}

func TestAnIssuerMustBeHTTPSOrLoopback(t *testing.T) {
	for _, testCase := range []struct {
		issuer   string
		accepted bool
	}{
		{"https://login.example.com", true}, {"https://login.example.com/tenant/1", true},
		{"http://127.0.0.1:8080", true}, {"http://localhost:8080", true},
		{"http://login.example.com", false}, {"ftp://login.example.com", false},
		{"login.example.com", false}, {"", false},
	} {
		accepted := usableIssuer(testCase.issuer) == nil
		if accepted != testCase.accepted {
			t.Errorf("%q accepted=%v, want %v", testCase.issuer, accepted, testCase.accepted)
		}
	}
}
func TestOSSIdentityRoutesExcludeNativeEnterpriseProtocols(t *testing.T) {
	for _, route := range (Handlers{}).Routes() {
		key := route.Method + " " + route.Pattern
		for _, retired := range []string{
			"/scim/", "/sign-in/saml/", "/identity-providers", "/directory-groups",
		} {
			if strings.Contains(key, retired) {
				t.Errorf("active OSS identity route %q contains retired surface %q", key, retired)
			}
		}
	}
}

func TestNewPasswordLength(t *testing.T) {
	for _, character := range []string{"a", "界", "🔑"} {
		for _, length := range []int{11, 12, 64, 65} {
			password := strings.Repeat(character, length)
			want := length >= 12 && length <= 64
			if got := validateNewPassword(password) == nil; got != want {
				t.Errorf("password length %d (%s): accepted=%v, want %v", length, character, got, want)
			}
		}
	}
	if validateNewPassword(strings.Repeat("a", 12)+"\xff") == nil {
		t.Fatal("invalid UTF-8 password accepted")
	}
}

func TestExistingPasswordCanBeRehashedOutsideNewLengthPolicy(t *testing.T) {
	for _, password := range []string{strings.Repeat("界", 4), strings.Repeat("a", 65)} {
		if validateNewPassword(password) == nil {
			t.Fatal("fixture must be outside the new password policy")
		}
		encoded, err := newPasswordHash(password)
		if err != nil {
			t.Fatal(err)
		}
		valid, rehash, err := verifyPassword(encoded, password)
		if err != nil || !valid || rehash {
			t.Fatalf("verified existing credential did not survive rehash: %v", err)
		}
	}
}
