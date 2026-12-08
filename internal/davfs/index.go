package davfs

import (
	"html/template"
	"net/http"
	"net/url"
	"path"
	"time"

	"github.com/pnzxr/tgfuse/internal/progress"
)

var indexTmpl = template.Must(template.New("index").Parse(`<!doctype html>
<meta charset="utf-8">
<title>{{.Path}}</title>
<style>body{font:14px system-ui,sans-serif;margin:2em}td{padding:2px 1.5em 2px 0}td+td{text-align:right}a{text-decoration:none}</style>
<h1>{{.Path}}</h1>
<table>
{{if .Up}}<tr><td><a href="{{.Up}}">../</a></td></tr>
{{end}}{{range .Rows}}<tr><td><a href="{{.Href}}">{{.Name}}</a></td><td>{{.Size}}</td><td>{{.Time}}</td></tr>
{{end}}</table>
`))

type indexRow struct{ Href, Name, Size, Time string }

// listing answers a browser's GET on a folder with a plain page, which webdav
// would refuse with 405. Everything else goes to next.
func listing(f *FS, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			next.ServeHTTP(w, r)
			return
		}
		p := path.Clean("/" + r.URL.Path)
		ino, err := f.resolve(r.Context(), p)
		if err != nil || !ino.IsDir {
			next.ServeHTTP(w, r) // a file, or a miss: webdav answers
			return
		}
		kids, err := f.DB.List(r.Context(), ino.ID)
		if err != nil {
			http.Error(w, "cannot list", http.StatusInternalServerError)
			return
		}
		href := func(name string, dir bool) string {
			u := (&url.URL{Path: path.Join(p, name)}).EscapedPath()
			if dir && u != "/" {
				u += "/"
			}
			return u
		}
		data := struct {
			Path, Up string
			Rows     []indexRow
		}{Path: p}
		if p != "/" {
			data.Up = href("..", true)
		}
		for _, k := range kids {
			row := indexRow{Href: href(k.Name, k.IsDir), Name: k.Name, Time: time.Unix(0, k.MtimeNS).Format("2006-01-02 15:04")}
			if k.IsDir {
				row.Name += "/"
			} else {
				row.Size = progress.Bytes(k.Size)
			}
			data.Rows = append(data.Rows, row)
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		indexTmpl.Execute(w, data)
	})
}
