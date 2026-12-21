package resource

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// Preload only parses: the set is reported, dated and refreshed by Initial,
// which parses again only a file that has changed since.
func TestPreloadLeavesEverythingButParsingToInitial(t *testing.T) {
	for _, c := range []struct {
		name, before, after string
		age                 time.Duration
		parses              int
		refreshed           bool
	}{
		{name: "свежий файл", before: "rules", after: "rules", parses: 1},
		{name: "файл, который пора обновить", before: "rules", after: "rules", age: 2 * time.Hour, parses: 1, refreshed: true},
		{name: "файл сменился", before: "rules", after: "other", parses: 2},
		{name: "битый файл", before: "broken", after: "broken", parses: 1, refreshed: true},
		{name: "файл появился позже", after: "rules", parses: 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			fetched := make(chan struct{}, 8)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				fetched <- struct{}{}
				_, _ = w.Write([]byte("fetched"))
			}))
			t.Cleanup(srv.Close)
			path := filepath.Join(t.TempDir(), "set.yaml")
			mod := time.Now().Add(-c.age).Truncate(time.Second)
			write := func(s string) {
				if err := os.WriteFile(path, []byte(s), 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(path, mod, mod); err != nil {
					t.Fatal(err)
				}
			}
			parses := map[string]int{}
			updates := make(chan string, 8)
			f := NewFetcher("set", time.Hour, NewHTTPVehicle(srv.URL, path, "", nil, time.Second, 0), nil, func(b []byte) (string, error) {
				if string(b) != "fetched" {
					parses[string(b)]++
				}
				if string(b) == "broken" {
					return "", errors.New("broken")
				}
				return string(b), nil
			}, func(s string) { updates <- s })
			t.Cleanup(func() { _ = f.Close() })

			if c.before != "" {
				write(c.before)
			}
			f.Preload()
			time.Sleep(50 * time.Millisecond)
			if len(updates) != 0 || len(fetched) != 0 || !f.UpdatedAt().IsZero() || f.backoff.Attempt() != 0 {
				t.Fatal("разбор заранее сделал больше, чем разбор")
			}
			write(c.after)
			if _, err := f.Initial(); err != nil {
				t.Fatal(err)
			}
			want := c.after
			if want == "broken" {
				want = "fetched"
			}
			if got := <-updates; got != want {
				t.Fatalf("загружено %q, а не %q", got, want)
			}
			if n := parses["rules"] + parses["other"] + parses["broken"]; n != c.parses {
				t.Fatalf("разобран %d раз, а не %d", n, c.parses)
			}
			if c.refreshed {
				select {
				case <-fetched:
				case <-time.After(5 * time.Second):
					t.Fatal("не скачан")
				}
				if want != "fetched" {
					<-updates
				}
				return
			}
			if !f.UpdatedAt().Equal(mod) {
				t.Fatalf("время набора %v, а не файла %v", f.UpdatedAt(), mod)
			}
			if f.preloaded != nil {
				t.Fatal("разобранное осталось в памяти")
			}
		})
	}
}
