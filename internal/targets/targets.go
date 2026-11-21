// Package targets parses targets.txt: "[tier]" headers, one name per line, '#' comments.
package targets

import (
	"bufio"
	"fmt"
	"os"
	"regexp"
	"strings"
)

type Target struct {
	Name string
	Tier string
}

var validName = regexp.MustCompile(`^[a-z][a-z0-9_]{3,30}[a-z0-9]$`)

// Valid reports whether name is a claimable Telegram username shape (5-32 chars).
func Valid(name string) bool {
	return validName.MatchString(name) && !strings.Contains(name, "__")
}

func Load(path string) ([]Target, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var out []Target
	seen := map[string]bool{}
	tier := ""
	sc := bufio.NewScanner(f)
	for line := 1; sc.Scan(); line++ {
		s := strings.TrimSpace(sc.Text())
		if i := strings.IndexByte(s, '#'); i >= 0 {
			s = strings.TrimSpace(s[:i])
		}
		switch {
		case s == "":
		case strings.HasPrefix(s, "[") && strings.HasSuffix(s, "]"):
			tier = s[1 : len(s)-1]
		default:
			name := strings.ToLower(strings.TrimPrefix(s, "@"))
			if !Valid(name) {
				return nil, fmt.Errorf("%s:%d: invalid username %q", path, line, s)
			}
			if !seen[name] {
				seen[name] = true
				out = append(out, Target{Name: name, Tier: tier})
			}
		}
	}
	return out, sc.Err()
}
