package store

import (
	"net/url"
	"strings"

	"github.com/warren-mesh/warren-mesh/sdk/go/lib/fsutil"
)

// dsnFor builds the DSN for the SQLite driver from a file path and a query
// string of driver parameters. The driver strips the query from a plain path
// and opens the rest as is, which is right for every platform path (a
// Windows `C:\dir\x.db` included). A path holding `?` would be cut at it, so
// that one case is written as a file URI with the path escaped.
func dsnFor(path, query string, win bool) string {
	if !strings.Contains(path, "?") {
		return path + "?" + query
	}
	return fileURI(path, win) + "?" + query
}

// fileURI writes a file path as a file: URI. A Windows volume path
// (C:\a\b.db) becomes file:///C:/a/b.db and a UNC path (\\host\share\x.db)
// file://host/share/x.db; SQLite rejects `file://C:/...` ("invalid uri
// authority"). win says to read the path with Windows rules, so the function
// can be tested on any platform.
func fileURI(path string, win bool) string {
	if win {
		path = strings.ReplaceAll(path, `\`, "/")
		if rest, ok := strings.CutPrefix(path, "//"); ok {
			host, p, _ := strings.Cut(rest, "/")
			u := url.URL{Scheme: "file", Host: host, Path: "/" + p}
			return u.String()
		}
		if len(path) >= 2 && path[1] == ':' {
			path = "/" + path
		}
	}
	u := url.URL{Scheme: "file", Path: path}
	return u.String()
}

// mainDSN is the DSN of the live database.
func mainDSN(path string) string {
	return dsnFor(path, "_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=fullfsync(1)&_pragma=checkpoint_fullfsync(1)&_txlock=immediate", fsutil.HasDriveVolumes)
}

// peekDSN is the DSN for reading a snapshot or a database that is not open:
// the plain path with writes refused by pragma, which needs no URI.
func peekDSN(path string) string {
	return dsnFor(path, "_pragma=query_only(1)", fsutil.HasDriveVolumes)
}
