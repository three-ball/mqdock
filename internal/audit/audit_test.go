package audit

import (
	"context"
	"testing"
	"time"

	"github.com/three-ball/mqdock/internal/store"
)

func TestLog(t *testing.T) {
	db, err := store.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	l, ctx := New(db), context.Background()
	for _, e := range []Entry{
		{UserID: 1, Username: "lan", Action: "publish", Target: "emqx test/a", Detail: map[string]any{"size": 3}},
		{Username: "", Action: "auth.login_failed"},
		{UserID: 2, Username: "minh", Action: "publish"},
	} {
		if err := l.Append(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	list := func(f Filter) []Entry {
		t.Helper()
		got, err := l.List(ctx, f)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	all := list(Filter{})
	if len(all) != 3 || all[0].Username != "minh" || all[2].Detail["size"] != 3.0 || all[1].UserID != 0 {
		t.Fatalf("%+v", all)
	}
	for name, c := range map[string]struct {
		f    Filter
		want int
	}{
		"user":   {Filter{Username: "LAN"}, 1},
		"action": {Filter{Action: "publish"}, 2},
		"page":   {Filter{Before: all[0].ID, Limit: 1}, 1},
		"since":  {Filter{Since: time.Now().Add(time.Hour)}, 0},
		"until":  {Filter{Until: time.Now().Add(time.Hour)}, 3},
		"quote":  {Filter{Username: "' OR 1=1 --"}, 0},
	} {
		if got := list(c.f); len(got) != c.want {
			t.Errorf("%s: %d entries", name, len(got))
		}
	}
	for _, q := range []string{"DELETE FROM audit_log", "UPDATE audit_log SET username = 'x'"} {
		if _, err := db.Exec(q); err == nil {
			t.Error(q, "was allowed")
		}
	}
}
