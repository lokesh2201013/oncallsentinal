package playbook

import (
	"os"
	"path/filepath"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type TaskDef struct {
	ID         string        `yaml:"id"`
	Handler    string        `yaml:"handler"`
	Timeout    time.Duration `yaml:"timeout"`
	MaxRetries int           `yaml:"max_retries"`
	DependsOn  []string      `yaml:"depends_on"`
}

type Playbook struct {
	Name    string    `yaml:"name"`
	Version string    `yaml:"version"`
	Tasks   []TaskDef `yaml:"tasks"`
}

type Registry struct {
	books map[string]*Playbook
}

func LoadFromDir(dir string) (*Registry, error) {
	r := &Registry{books: make(map[string]*Playbook)}
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".yaml") {
			continue
		}
		data, _ := os.ReadFile(filepath.Join(dir, e.Name()))
		var p Playbook
		yaml.Unmarshal(data, &p)
		r.books[p.Name] = &p
	}
	return r, nil
}

func (r *Registry) Select(name string) *Playbook {
	return r.books[name]
}
