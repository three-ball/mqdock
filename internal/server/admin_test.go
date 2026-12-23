package server

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/three-ball/mqdock/internal/audit"
)

type auditPage struct{ Entries []audit.Entry }

func TestAdminOnly(t *testing.T) {
	e := newEnv(t, nil)
	for _, role := range []string{"viewer", "editor"} {
		c := e.login(role)
		for _, call := range [][3]string{
			{"GET", "/api/users", ""},
			{"POST", "/api/users", `{"username":"x","password":"` + pw + `","role":"admin"}`},
			{"PATCH", "/api/users/1", `{"role":"admin"}`},
			{"GET", "/api/audit", ""},
		} {
			if w := e.request(c, call[0], call[1], call[2]); w.Code != 403 {
				t.Errorf("%s %s as %s: %d", call[0], call[1], role, w.Code)
			}
		}
	}
	if w := e.request(nil, "GET", "/api/users", ""); w.Code != 401 {
		t.Error("signed out:", w.Code)
	}
}

func TestUserAdmin(t *testing.T) {
	e := newEnv(t, nil)
	admin := e.login("admin")
	w := e.request(admin, "POST", "/api/users", `{"username":"lan","password":"`+pw+`","role":"viewer"}`)
	if w.Code != 201 {
		t.Fatal(w.Code, w.Body)
	}
	id := strconv.FormatInt(decode[userJSON](t, w).ID, 10)
	lan := e.login("lan")
	if w := e.request(admin, "PATCH", "/api/users/"+id, `{"role":"editor","password":"another long password"}`); w.Code != 200 {
		t.Fatal(w.Code, w.Body)
	}
	if w := e.request(lan, "GET", "/api/auth/me", ""); w.Code != 401 {
		t.Error("the session survived a role change:", w.Code)
	}
	for _, tt := range []struct {
		method, path, body string
		want               int
	}{
		{"POST", "/api/users", `{"username":"lan","password":"` + pw + `","role":"viewer"}`, 409},
		{"POST", "/api/users", `{"username":"an","password":"short","role":"viewer"}`, 400},
		{"PATCH", "/api/users/999", `{"disabled":true}`, 404},
		{"PATCH", "/api/users/x", `{"disabled":true}`, 404},
		{"PATCH", "/api/users/3", `{"disabled":true}`, 409}, // the only admin
	} {
		if w := e.request(admin, tt.method, tt.path, tt.body); w.Code != tt.want {
			t.Errorf("%s %s %s: %d %s", tt.method, tt.path, tt.body, w.Code, w.Body)
		}
	}
	e.request(nil, "POST", "/api/auth/login", `{"username":"hunter2 typed here","password":"x"}`)
	e.request(nil, "POST", "/api/auth/login", `{"username":"lan","password":"wrong password"}`)

	w = e.request(admin, "GET", "/api/audit", "")
	text := w.Body.String()
	var page auditPage
	if err := json.Unmarshal([]byte(text), &page); err != nil {
		t.Fatal(err)
	}
	var actions []string
	for _, a := range page.Entries {
		actions = append(actions, a.Action+" "+a.Username)
	}
	want := "auth.login_failed lan,auth.login_failed ,user.update admin,auth.login lan,user.create admin,auth.login admin"
	if got := strings.Join(actions, ","); got != want {
		t.Errorf("\n got %s\nwant %s", got, want)
	}
	for _, secret := range []string{pw, "another long", "hunter2"} {
		if strings.Contains(text, secret) {
			t.Errorf("the audit log holds %q", secret)
		}
	}
	if w := e.request(admin, "GET", "/api/audit?action=user.create&limit=1", ""); len(decode[auditPage](t, w).Entries) != 1 {
		t.Error("filter")
	}
	if w := e.request(admin, "GET", "/api/audit?since=yesterday", ""); w.Code != 400 {
		t.Error("bad since:", w.Code)
	}
}
