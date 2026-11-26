package example

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/PlakarKorp/integration-sdk"
)

// localdir creates a directory a snapshot is restored into with the fs
// exporter. It is the smallest provisioner there is: no provider, no
// credentials, so a restore into a provisioned target can be tried anywhere.
type localdir struct {
	baseDir string
	// sftpBase and identity, when set, hand the directory back as an sftp
	// target: the base URL an SFTP server serves baseDir at, and the key
	// file that logs into it. Without them the target is the fs exporter.
	sftpBase string
	identity string
}

// NewProvisioner takes the connector's configuration: where directories are
// created and how a restore reaches them. What one directory is made of comes
// with each Provision.
func NewProvisioner(ctx context.Context, params map[string]string) (integration.Provisioner, error) {
	p := &localdir{
		baseDir:  params["base_dir"],
		sftpBase: strings.TrimRight(params["sftp_base"], "/"),
		identity: params["ssh_identity"],
	}
	if p.baseDir == "" || !filepath.IsAbs(p.baseDir) {
		return nil, errors.New("base_dir: an absolute path is required")
	}
	return p, nil
}

func (p *localdir) Ping(ctx context.Context) error {
	info, err := os.Stat(p.baseDir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return fmt.Errorf("%s is not a directory", p.baseDir)
	}
	return nil
}

func (p *localdir) Provision(ctx context.Context, req integration.ProvisionRequest) (*integration.ProvisionResponse, error) {
	parent, prefix, flavor := req.Params["parent"], req.Params["name_prefix"], req.Params["flavor"]
	if prefix == "" {
		prefix = "restore"
	}
	if strings.ContainsAny(prefix+parent, `/\`) {
		return nil, errors.New("name_prefix and parent must be single path components")
	}
	name := prefix + "-" + time.Now().UTC().Format("20060102-150405")
	if job := req.Labels["plakman.job"]; job != "" {
		name += "-" + job
	}
	dir := filepath.Join(p.baseDir, parent, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	// The flavor is a stand-in for what a cloud provisioner would size the
	// resource with; recording it makes the chosen value visible on disk.
	if flavor != "" {
		if err := os.WriteFile(filepath.Join(dir, ".flavor"), []byte(flavor+"\n"), 0o644); err != nil {
			return nil, err
		}
	}
	res := &integration.ProvisionResponse{
		Handle:   dir,
		Protocol: "fs",
		Target:   map[string]string{"location": "fs://" + dir},
	}
	if p.sftpBase != "" {
		rel, _ := filepath.Rel(p.baseDir, dir)
		res.Protocol = "sftp"
		res.Target = map[string]string{
			"location":                 p.sftpBase + "/" + filepath.ToSlash(rel),
			"identity":                 p.identity,
			"insecure_ignore_host_key": "true",
		}
	}
	return res, nil
}

// Complete has nothing to build: a directory is a container the restore
// fills. It leaves a marker, so the step shows on disk.
func (p *localdir) Complete(ctx context.Context, req integration.CompleteRequest) (*integration.CompleteResponse, error) {
	if err := p.contains(req.Handle); err != nil {
		return nil, err
	}
	if err := os.WriteFile(filepath.Join(req.Handle, ".completed"), []byte(time.Now().UTC().Format(time.RFC3339)+"\n"), 0o644); err != nil {
		return nil, err
	}
	return &integration.CompleteResponse{}, nil
}

// contains refuses a handle that is not a directory under baseDir.
func (p *localdir) contains(handle string) error {
	rel, err := filepath.Rel(p.baseDir, handle)
	if err != nil || rel == "." || strings.HasPrefix(rel, "..") {
		return fmt.Errorf("%s is not under %s", handle, p.baseDir)
	}
	return nil
}

func (p *localdir) Deprovision(ctx context.Context, handle string) error {
	if err := p.contains(handle); err != nil {
		return err
	}
	return os.RemoveAll(handle)
}

func (p *localdir) Close(ctx context.Context) error { return nil }

// flavors are the sizes the form offers, with the attributes a table shows.
var flavors = []integration.Option{
	{Value: "small", Label: "Small", State: integration.OptionAvailable,
		Attributes: map[string]string{"cpu": "1", "ram": "1073741824", "price": "0.01", "stock": "available"}},
	{Value: "medium", Label: "Medium", State: integration.OptionAvailable,
		Attributes: map[string]string{"cpu": "2", "ram": "4294967296", "price": "0.04", "stock": "available"}},
	{Value: "large", Label: "Large", State: integration.OptionWarning, Reason: "Low stock.",
		Attributes: map[string]string{"cpu": "8", "ram": "34359738368", "price": "0.32", "stock": "low"}},
	{Value: "huge", Label: "Huge", State: integration.OptionUnavailable, Reason: "Out of stock.",
		Attributes: map[string]string{"cpu": "32", "ram": "137438953472", "price": "1.28", "stock": "out"}},
}

// Resolver answers the two dynamic fields of the parameters form: the
// flavors, a fixed list, and the directories under base_dir, which comes
// from the connector's configuration.
type Resolver struct{}

func (Resolver) Resolve(ctx context.Context, req integration.ResolveRequest) (*integration.ResolveResponse, error) {
	switch req.Resolver {
	case "flavors":
		return resolveFlavors(req), nil
	case "dirs":
		return resolveDirs(req)
	default:
		return nil, fmt.Errorf("unknown resolver %q", req.Resolver)
	}
}

func resolveFlavors(req integration.ResolveRequest) *integration.ResolveResponse {
	res := &integration.ResolveResponse{
		Search: integration.SearchLocal,
		Columns: []integration.Column{
			{Key: "cpu", Label: "vCPU", Type: integration.ColumnNumber},
			{Key: "ram", Label: "RAM", Type: integration.ColumnBytes},
			{Key: "price", Label: "Price", Type: integration.ColumnMoney, Currency: "EUR", Per: "hour"},
			{Key: "stock", Label: "Stock", Type: integration.ColumnBadge,
				Tones: map[string]string{"available": "success", "low": "warning", "out": "danger"}},
		},
	}
	for _, f := range flavors {
		if len(req.Values) > 0 && !contains(req.Values, f.Value) {
			continue
		}
		res.Options = append(res.Options, f)
	}
	return res
}

func resolveDirs(req integration.ResolveRequest) (*integration.ResolveResponse, error) {
	baseDir := req.Params["base_dir"]
	if baseDir == "" {
		return nil, errors.New("base_dir is required")
	}
	entries, err := os.ReadDir(baseDir)
	if err != nil {
		return nil, err
	}
	res := &integration.ResolveResponse{Search: integration.SearchLocal}
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		if len(req.Values) > 0 && !contains(req.Values, e.Name()) {
			continue
		}
		res.Options = append(res.Options, integration.Option{
			Value: e.Name(), Label: e.Name(), State: integration.OptionAvailable,
		})
	}
	sort.Slice(res.Options, func(i, j int) bool { return res.Options[i].Value < res.Options[j].Value })
	return res, nil
}

func contains(list []string, v string) bool {
	for _, s := range list {
		if s == v {
			return true
		}
	}
	return false
}
