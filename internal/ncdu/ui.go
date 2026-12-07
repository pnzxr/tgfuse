//go:build linux || darwin

package ncdu

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/pnzxr/tgfuse/internal/progress"
)

// Browse runs the interactive browser on the terminal until q or ctx ends.
func Browse(ctx context.Context, start *Node) error {
	in, out := os.Stdin, os.Stdout
	restore, err := makeRaw(int(in.Fd()))
	if err != nil {
		return err
	}
	defer restore()
	io.WriteString(out, "\x1b[?1049h\x1b[?25l") // alternate screen, hide cursor
	defer io.WriteString(out, "\x1b[?25h\x1b[?1049l")

	keys := make(chan string)
	go func() { // ends with the process; a blocked Read cannot be cancelled
		buf := make([]byte, 16)
		for {
			n, err := in.Read(buf)
			if err != nil {
				close(keys)
				return
			}
			keys <- string(buf[:n])
		}
	}()

	v := &view{cur: start}
	for {
		rows, cols := size(int(out.Fd()))
		io.WriteString(out, v.render(rows, cols))
		select {
		case <-ctx.Done():
			return nil
		case k, ok := <-keys:
			if !ok || !v.key(k, rows) {
				return nil
			}
		}
	}
}

// view is the browser's state: a directory, the selected row, the scroll.
type view struct {
	cur    *Node
	sel    int
	top    int
	byName bool
}

// key applies one key press; false means quit.
func (v *view) key(k string, rows int) bool {
	page := max(rows-5, 1)
	switch k {
	case "q", "Q", "\x03":
		return false
	case "\x1b[A", "k":
		v.sel--
	case "\x1b[B", "j":
		v.sel++
	case "\x1b[5~":
		v.sel -= page
	case "\x1b[6~", " ":
		v.sel += page
	case "g", "\x1b[H":
		v.sel = 0
	case "G", "\x1b[F":
		v.sel = len(v.cur.Kids) - 1
	case "\x1b[C", "l", "\r", "\n":
		if v.sel < len(v.cur.Kids) && v.cur.Kids[v.sel].IsDir {
			v.cur, v.sel, v.top = v.cur.Kids[v.sel], 0, 0
		}
	case "\x1b[D", "h", "\x7f", "\b":
		if p := v.cur.Parent; p != nil {
			v.sel = 0
			for i, c := range p.Kids {
				if c == v.cur {
					v.sel = i
				}
			}
			v.cur, v.top = p, 0
		}
	case "s":
		v.byName = !v.byName
		v.cur.SortKids(v.byName)
		v.sel, v.top = 0, 0
	}
	v.sel = max(0, min(v.sel, len(v.cur.Kids)-1))
	return true
}

// render draws the whole screen as one string.
func (v *view) render(rows, cols int) string {
	list := max(rows-4, 1) // header, rule, footer rule, footer
	if v.sel < v.top {
		v.top = v.sel
	}
	if v.sel >= v.top+list {
		v.top = v.sel - list + 1
	}
	var b strings.Builder
	b.WriteString("\x1b[H\x1b[2J")
	b.WriteString(clip(fmt.Sprintf("tgfuse ncdu  %s", v.cur.Path()), cols) + "\r\n")
	b.WriteString(strings.Repeat("-", cols) + "\r\n")
	for i := v.top; i < min(v.top+list, len(v.cur.Kids)); i++ {
		b.WriteString(clip(row(v.cur, v.cur.Kids[i], i == v.sel), cols) + "\r\n")
	}
	if len(v.cur.Kids) == 0 {
		b.WriteString("  (empty)\r\n")
	}
	fmt.Fprintf(&b, "\x1b[%d;1H%s\r\n", rows-1, strings.Repeat("-", cols))
	order := "size"
	if v.byName {
		order = "name"
	}
	b.WriteString(clip(fmt.Sprintf("Total %s in %d files   sort: %s   up/down move  enter/right open  left back  s sort  q quit",
		progress.Bytes(v.cur.Size), v.cur.Files, order), cols))
	return b.String()
}

// row is one line: size, a bar of its share of the directory, the name.
func row(dir, n *Node, selected bool) string {
	const barW = 10
	filled := 0
	if dir.Size > 0 {
		filled = int(int64(barW) * n.Size / dir.Size)
	}
	name := n.Name
	if n.IsDir {
		name = "/" + name
	}
	mark := " "
	if selected {
		mark = ">"
	}
	line := fmt.Sprintf("%s %10s [%s%s] %s", mark, progress.Bytes(n.Size),
		strings.Repeat("#", filled), strings.Repeat(" ", barW-filled), name)
	if selected {
		return "\x1b[7m" + line + "\x1b[0m"
	}
	return line
}

// clip cuts s to width columns, keeping escape codes intact.
func clip(s string, width int) string {
	var b strings.Builder
	cols, esc := 0, false
	for _, r := range s {
		switch {
		case esc:
			b.WriteRune(r)
			esc = r != 'm'
		case r == '\x1b':
			b.WriteRune(r)
			esc = true
		case cols < width:
			b.WriteRune(r)
			cols++
		}
	}
	return b.String()
}
