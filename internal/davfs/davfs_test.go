package davfs

import (
	"bytes"
	"context"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pnzxr/tgfuse/internal/engine/cache"
	"github.com/pnzxr/tgfuse/internal/engine/reader"
	"github.com/pnzxr/tgfuse/internal/meta"
	"github.com/pnzxr/tgfuse/internal/pool"
	"github.com/pnzxr/tgfuse/internal/tg"
	"github.com/pnzxr/tgfuse/internal/transfer"
)

const (
	part    = 4096
	segSize = 3*part + 1000
	block   = 2 * part
)

var bg = context.Background()

func init() { failDelay = 50 * time.Millisecond } // the real second would make the tests crawl

type counting struct {
	tg.Transport
	reads atomic.Int32
}

func (c *counting) ReadRange(ctx context.Context, id int, off, n int64, w io.Writer) error {
	c.reads.Add(1)
	return c.Transport.ReadRange(ctx, id, off, n, w)
}

// rig serves one uploaded file, "movie.mkv", of 5 segments' worth of random bytes.
func rig(t *testing.T) (*httptest.Server, []byte, *counting) {
	return rigAccess(t, Access{Loopback: true})
}

func rigAccess(t *testing.T, a Access) (*httptest.Server, []byte, *counting) {
	return rigKeys(t, a, nil, nil)
}

// rigKeys stores the file encrypted with upKey (nil: in the clear) and serves
// it with srvKey.
func rigKeys(t *testing.T, a Access, upKey, srvKey []byte) (*httptest.Server, []byte, *counting) {
	t.Helper()
	db, err := meta.Open(bg, filepath.Join(t.TempDir(), "t.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	bot := &counting{Transport: tg.NewMockChannel().NewBot(part)}
	p, err := pool.New([]tg.Transport{bot}, pool.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	ca, err := cache.Open(cache.Options{Dir: t.TempDir(), MemBytes: 4 * block, DiskBytes: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(bg)
	t.Cleanup(cancel)
	env := &transfer.Env{DB: db, P: p, ChannelID: -1001, SegSize: segSize, PartSize: part, Parallel: 2, Key: upKey}
	data := make([]byte, 5*segSize-77)
	for i := range data {
		data[i] = byte(rand.IntN(256))
	}
	local := filepath.Join(t.TempDir(), "src")
	if err := os.WriteFile(local, data, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := transfer.Upload(bg, env, local, "movie.mkv"); err != nil {
		t.Fatal(err)
	}
	src := reader.New(ctx, p, ca, block)
	src.RAMin, src.RAMax, src.Slack = block, 4*block, block
	src.SetKey(srvKey)
	srv := httptest.NewServer(Handler(&FS{DB: db, Src: src, ChannelID: -1001}, a))
	t.Cleanup(srv.Close)
	return srv, data, bot
}

func do(t *testing.T, method, url string, hdr map[string]string, host string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(method, url, strings.NewReader(""))
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	if host != "" {
		req.Host = host
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func TestGetAndRange(t *testing.T) {
	srv, data, _ := rig(t)
	resp := do(t, "GET", srv.URL+"/movie.mkv", nil, "")
	got, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || !bytes.Equal(got, data) {
		t.Fatalf("GET: status %d, %d bytes, equal=%v", resp.StatusCode, len(got), bytes.Equal(got, data))
	}
	// A seek into the middle, across a segment boundary.
	lo, hi := int64(2*segSize-100), int64(2*segSize+5000)
	resp = do(t, "GET", srv.URL+"/movie.mkv", map[string]string{"Range": "bytes=" + itoa(lo) + "-" + itoa(hi)}, "")
	got, _ = io.ReadAll(resp.Body)
	if resp.StatusCode != 206 || !bytes.Equal(got, data[lo:hi+1]) {
		t.Fatalf("Range: status %d, %d bytes, equal=%v", resp.StatusCode, len(got), bytes.Equal(got, data[lo:hi+1]))
	}
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

func TestListingNeverReadsTelegram(t *testing.T) {
	srv, _, bot := rig(t)
	before := bot.reads.Load()
	resp := do(t, "PROPFIND", srv.URL+"/", map[string]string{"Depth": "1"}, "")
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 207 || !strings.Contains(string(body), "movie.mkv") {
		t.Fatalf("PROPFIND: status %d body %s", resp.StatusCode, body)
	}
	if n := bot.reads.Load() - before; n != 0 {
		t.Fatalf("listing made %d Telegram reads", n)
	}
}

func TestGuard(t *testing.T) {
	srv, _, _ := rig(t)
	for _, m := range []string{"PUT", "COPY", "LOCK", "UNLOCK", "PROPPATCH", "POST", "PATCH"} {
		if c := do(t, m, srv.URL+"/movie.mkv", map[string]string{"Destination": srv.URL + "/x", "Depth": "0"}, "").StatusCode; c != http.StatusMethodNotAllowed {
			t.Errorf("%s: status %d, want 405", m, c)
		}
	}
	for _, h := range []string{"evil.example.com", "evil.example.com:8384", "127.0.0.1.evil.com", "0.0.0.0:80"} {
		if c := do(t, "GET", srv.URL+"/movie.mkv", nil, h).StatusCode; c != http.StatusForbidden {
			t.Errorf("Host %q: status %d, want 403", h, c)
		}
	}
	for _, d := range []string{"", "infinity", "2"} {
		hdr := map[string]string{}
		if d != "" {
			hdr["Depth"] = d
		}
		if c := do(t, "PROPFIND", srv.URL+"/", hdr, "").StatusCode; c != http.StatusForbidden {
			t.Errorf("PROPFIND Depth %q: status %d, want 403", d, c)
		}
	}
	for _, p := range []string{"/../../etc/passwd", "/%2e%2e/%2e%2e/etc/passwd", "/movie.mkv/../../etc/passwd", "/missing"} {
		if c := do(t, "GET", srv.URL+p, nil, "").StatusCode; c != http.StatusNotFound && c != http.StatusMovedPermanently {
			t.Errorf("GET %s: status %d, want 404", p, c)
		}
	}
}

func TestLogin(t *testing.T) {
	srv, data, _ := rigAccess(t, Access{Loopback: true, User: "me", Password: "correct horse battery"})
	req := func(u, p string) int {
		r, _ := http.NewRequest("GET", srv.URL+"/movie.mkv", nil)
		if u != "" || p != "" {
			r.SetBasicAuth(u, p)
		}
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		got, _ := io.ReadAll(resp.Body)
		if resp.StatusCode == 200 && !bytes.Equal(got, data) {
			t.Error("wrong body")
		}
		return resp.StatusCode
	}
	if c := req("me", "correct horse battery"); c != 200 {
		t.Errorf("right login: %d", c)
	}
	for _, c := range [][2]string{{"", ""}, {"me", "wrong"}, {"you", "correct horse battery"}, {"me", ""}} {
		if got := req(c[0], c[1]); got != 401 {
			t.Errorf("login %q: %d, want 401", c, got)
		}
	}
	// Without a login configured the rest of the guard still applies, and
	// a network server (Loopback false) accepts any Host.
	net, _, _ := rigAccess(t, Access{User: "me", Password: "correct horse battery"})
	r, _ := http.NewRequest("GET", net.URL+"/movie.mkv", nil)
	r.Host = "files.example.com"
	r.SetBasicAuth("me", "correct horse battery")
	resp, err := http.DefaultClient.Do(r)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Errorf("network server, right login: %d", resp.StatusCode)
	}
}

func TestFailedLoginQueueIsBounded(t *testing.T) {
	srv, _, _ := rigAccess(t, Access{Loopback: true, User: "me", Password: "correct horse battery"})
	const n = maxFailQueue + 40
	codes := make(chan int, n)
	for range n {
		go func() {
			r, _ := http.NewRequest("GET", srv.URL+"/movie.mkv", nil)
			r.SetBasicAuth("me", "wrong")
			resp, err := http.DefaultClient.Do(r)
			if err != nil {
				codes <- -1
				return
			}
			resp.Body.Close()
			codes <- resp.StatusCode
		}()
	}
	var tooMany int
	for range n {
		if <-codes == http.StatusTooManyRequests {
			tooMany++
		}
	}
	if tooMany == 0 {
		t.Fatal("a flood of failed logins was never turned away")
	}
}

// Encrypted files: served with the key, still listed without it, but a GET
// without the right key is refused up front instead of sending garbage.
func TestEncryptedFiles(t *testing.T) {
	key := bytes.Repeat([]byte{5}, 32)
	srv, data, _ := rigKeys(t, Access{Loopback: true}, key, key)
	resp := do(t, "GET", srv.URL+"/movie.mkv", nil, "")
	got, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || !bytes.Equal(got, data) {
		t.Fatalf("GET with the key: status %d, equal=%v", resp.StatusCode, bytes.Equal(got, data))
	}

	for name, wrong := range map[string][]byte{"no key": nil, "wrong key": bytes.Repeat([]byte{6}, 32)} {
		srv, _, _ := rigKeys(t, Access{Loopback: true}, key, wrong)
		resp := do(t, "PROPFIND", srv.URL+"/", map[string]string{"Depth": "1"}, "")
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != 207 || !strings.Contains(string(body), "movie.mkv") {
			t.Fatalf("%s: the listing broke: status %d", name, resp.StatusCode)
		}
		resp = do(t, "GET", srv.URL+"/movie.mkv", nil, "")
		body, _ = io.ReadAll(resp.Body)
		if resp.StatusCode == 200 || len(body) > 200 {
			t.Fatalf("%s: GET gave status %d and %d bytes", name, resp.StatusCode, len(body))
		}
	}
}

func TestMove(t *testing.T) {
	srv, data, _ := rig(t)
	mv := func(from, to string, hdr map[string]string) int {
		h := map[string]string{"Destination": srv.URL + to}
		for k, v := range hdr {
			h[k] = v
		}
		return do(t, "MOVE", srv.URL+from, h, "").StatusCode
	}
	if c := mv("/movie.mkv", "/renamed.mkv", nil); c != http.StatusCreated {
		t.Fatalf("rename: status %d, want 201", c)
	}
	if c := do(t, "GET", srv.URL+"/movie.mkv", nil, "").StatusCode; c != http.StatusNotFound {
		t.Errorf("old name: status %d, want 404", c)
	}
	resp := do(t, "GET", srv.URL+"/renamed.mkv", nil, "")
	if got, _ := io.ReadAll(resp.Body); !bytes.Equal(got, data) {
		t.Error("renamed file content differs")
	}
	// Into a folder that does not exist: refused. Over an existing name, with or without Overwrite: refused.
	if c := mv("/renamed.mkv", "/nodir/x.mkv", nil); c < 400 { // webdav answers 403 for any Rename error
		t.Errorf("missing folder: status %d, must be refused", c)
	}
	if c := mv("/renamed.mkv", "/renamed.mkv.bak", map[string]string{"Overwrite": "F"}); c != http.StatusCreated {
		t.Fatalf("second rename: status %d", c)
	}
	if c := mv("/renamed.mkv.bak", "/", map[string]string{"Overwrite": "T"}); c == http.StatusCreated || c == http.StatusNoContent {
		t.Errorf("move onto the root: status %d, must be refused", c)
	}
	if c := do(t, "GET", srv.URL+"/renamed.mkv.bak", nil, "").StatusCode; c != http.StatusOK {
		t.Errorf("file lost after refused move: status %d", c)
	}
}

func TestMkcolAndDelete(t *testing.T) {
	srv, _, _ := rig(t)
	if c := do(t, "MKCOL", srv.URL+"/a/", nil, "").StatusCode; c != http.StatusCreated {
		t.Fatalf("MKCOL: status %d, want 201", c)
	}
	if c := do(t, "MKCOL", srv.URL+"/a/", nil, "").StatusCode; c < 400 {
		t.Errorf("MKCOL on an existing name: status %d, must be refused", c)
	}
	if c := do(t, "MKCOL", srv.URL+"/x/y/", nil, "").StatusCode; c != http.StatusConflict {
		t.Errorf("MKCOL with a missing parent: status %d, want 409", c)
	}
	dst := map[string]string{"Destination": srv.URL + "/a/movie.mkv"}
	if c := do(t, "MOVE", srv.URL+"/movie.mkv", dst, "").StatusCode; c != http.StatusCreated {
		t.Fatalf("move into the new folder: status %d", c)
	}
	if c := do(t, "DELETE", srv.URL+"/a/movie.mkv", nil, "").StatusCode; c != http.StatusNoContent {
		t.Fatalf("DELETE file: status %d, want 204", c)
	}
	if c := do(t, "GET", srv.URL+"/a/movie.mkv", nil, "").StatusCode; c != http.StatusNotFound {
		t.Errorf("deleted file: status %d, want 404", c)
	}
	if c := do(t, "DELETE", srv.URL+"/a/", nil, "").StatusCode; c != http.StatusNoContent {
		t.Errorf("DELETE of an empty folder: status %d, want 204", c)
	}
	if c := do(t, "DELETE", srv.URL+"/", nil, "").StatusCode; c < 400 {
		t.Errorf("DELETE of the root: status %d, must be refused", c)
	}
	if c := do(t, "DELETE", srv.URL+"/a/", nil, "").StatusCode; c != http.StatusNotFound {
		t.Errorf("DELETE of a missing folder: status %d, want 404", c)
	}
}

// A MOVE with Overwrite: T makes webdav call RemoveAll on the destination; the
// destination must survive.
func TestMoveNeverDeletesDestination(t *testing.T) {
	srv, _, _ := rig(t)
	do(t, "MKCOL", srv.URL+"/a/", nil, "")
	c := do(t, "MOVE", srv.URL+"/movie.mkv", map[string]string{"Destination": srv.URL + "/a", "Overwrite": "T"}, "").StatusCode
	if c < 400 {
		t.Errorf("move onto an existing folder: status %d, must be refused", c)
	}
	if c := do(t, "GET", srv.URL+"/movie.mkv", nil, "").StatusCode; c != http.StatusOK {
		t.Errorf("source lost: status %d", c)
	}
	if c := do(t, "PROPFIND", srv.URL+"/a/", map[string]string{"Depth": "0"}, "").StatusCode; c != http.StatusMultiStatus {
		t.Errorf("destination folder lost: status %d", c)
	}
}

func TestBrowserListing(t *testing.T) {
	srv, _, _ := rig(t)
	do(t, "MKCOL", srv.URL+"/%3Cb%3Ex%20%23y/", nil, "") // a folder named "<b>x #y"
	get := func(p string) (int, string, string) {
		resp := do(t, "GET", srv.URL+p, nil, "")
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, resp.Header.Get("Content-Type"), string(b)
	}
	c, ct, body := get("/")
	if c != http.StatusOK || !strings.HasPrefix(ct, "text/html") || !strings.Contains(body, `href="/movie.mkv"`) {
		t.Fatalf("GET /: %d %q\n%s", c, ct, body)
	}
	if strings.Contains(body, "<b>x") || !strings.Contains(body, "&lt;b&gt;x #y/") || !strings.Contains(body, `href="/%3Cb%3Ex%20%23y/"`) {
		t.Errorf("folder name not escaped:\n%s", body)
	}
	if c, _, body := get("/%3Cb%3Ex%20%23y/"); c != http.StatusOK || !strings.Contains(body, `href="/"`) {
		t.Errorf("sub folder: %d\n%s", c, body)
	}
	if c, _, _ := get("/missing/"); c != http.StatusNotFound {
		t.Errorf("missing: %d", c)
	}
	if c, ct, _ := get("/movie.mkv"); c != http.StatusOK || strings.HasPrefix(ct, "text/html") {
		t.Errorf("a file must still download: %d %q", c, ct)
	}
}

func TestDeleteNonEmptyFolder(t *testing.T) {
	srv, _, _ := rig(t)
	do(t, "MKCOL", srv.URL+"/a/", nil, "")
	do(t, "MKCOL", srv.URL+"/a/b/", nil, "")
	do(t, "MOVE", srv.URL+"/movie.mkv", map[string]string{"Destination": srv.URL + "/a/b/movie.mkv"}, "")
	if c := do(t, "DELETE", srv.URL+"/a/", nil, "").StatusCode; c != http.StatusNoContent {
		t.Fatalf("DELETE of a folder with things in it: status %d, want 204", c)
	}
	for _, p := range []string{"/a/", "/a/b/movie.mkv"} {
		if c := do(t, "GET", srv.URL+p, nil, "").StatusCode; c != http.StatusNotFound {
			t.Errorf("GET %s after delete: %d, want 404", p, c)
		}
	}
}
