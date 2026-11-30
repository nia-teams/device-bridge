package childenv

import (
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
)

func key(name string) string {
	if runtime.GOOS == "windows" {
		return strings.ToUpper(name)
	}
	return name
}

func Merge(overrides map[string]string, home string) map[string]string {
	env := make(map[string]string)
	for _, item := range os.Environ() {
		// Windows may expose per-drive entries starting with an equals sign.
		name, value, ok := strings.Cut(item, "=")
		if ok && name != "" {
			env[key(name)] = value
		}
	}
	names := make([]string, 0, len(overrides))
	for name := range overrides {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		env[key(name)] = overrides[name]
	}
	if home != "" {
		path := filepath.Join(home, ".nia", "bin")
		if env["PATH"] != "" {
			path += string(os.PathListSeparator) + env["PATH"]
		}
		env["PATH"] = path
	}
	return env
}

func List(env map[string]string) []string {
	list := make([]string, 0, len(env))
	for name, value := range env {
		list = append(list, name+"="+value)
	}
	sort.Strings(list)
	return list
}
