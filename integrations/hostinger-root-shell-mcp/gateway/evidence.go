package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const evidenceDir = "/var/lib/registry-gateway-evidence"
const evidenceLimit = 128
const evidenceMaxBytes = 512 * 1024

var commitPattern = regexp.MustCompile("^[0-9a-f]{40,64}$")
var metricNames = map[string]bool{
	"mcp_auth_rpc_batches_failed_total": true,
	"mcp_auth_idp_exchange_throttled_total": true,
	"process_start_time_seconds": true,
}

type observation struct {
	ObservedAt int64              `json:"observed_at_epoch"`
	Source     string             `json:"source_commit_hint,omitempty"`
	Deployment string             `json:"deployment_id_sha256,omitempty"`
	Container  string             `json:"container_name_sha256,omitempty"`
	Resource   string             `json:"resource_uuid_sha256,omitempty"`
	Ready      bool               `json:"ready"`
	MetricsOK  bool               `json:"metrics_observed"`
	Metrics    map[string]float64 `json:"metrics"`
}

type journal struct {
	Records []observation `json:"records"`
	Evicted int           `json:"evicted"`
}

func firstEnv(keys ...string) string {
	for _, key := range keys {
		if v := os.Getenv(key); v != "" {
			return v
		}
	}
	return ""
}

func digest(value string) string {
	if len(value) == 0 || len(value) > 128 {
		return ""
	}
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

// Only fixed unlabeled numeric metric families; never retain labels or text.
func readMetrics(r io.Reader) (map[string]float64, error) {
	raw, err := io.ReadAll(io.LimitReader(r, evidenceMaxBytes+1))
	if err != nil || len(raw) > evidenceMaxBytes {
		return nil, errors.New("metrics unavailable")
	}
	out := map[string]float64{}
	scanner := bufio.NewScanner(strings.NewReader(string(raw)))
	for scanner.Scan() {
		fields := strings.Fields(scanner.Text())
		if len(fields) != 2 || !metricNames[fields[0]] {
			continue
		}
		name := fields[0]
		value, err := strconv.ParseFloat(fields[1], 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
			return nil, errors.New("invalid metric observation")
		}
		if _, exists := out[name]; exists {
			return nil, errors.New("duplicate metric observation")
		}
		out[name] = value
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if _, ok := out["process_start_time_seconds"]; !ok {
		return nil, errors.New("missing process identity")
	}
	return out, nil
}

func collectEvidence(c *http.Client, ready bool) observation {
	source := firstEnv("REGISTRY_SOURCE_COMMIT", "SOURCE_COMMIT")
	if !commitPattern.MatchString(source) {
		source = ""
	}
	o := observation{ObservedAt: time.Now().Unix(), Source: source,
		Deployment: digest(firstEnv("REGISTRY_DEPLOYMENT_ID", "COOLIFY_DEPLOYMENT_UUID", "COOLIFY_DEPLOYMENT_ID")),
		Container: digest(os.Getenv("COOLIFY_CONTAINER_NAME")),
		Resource: digest(os.Getenv("COOLIFY_RESOURCE_UUID")),
		Ready: ready, Metrics: map[string]float64{}}
	response, err := c.Get("http://127.0.0.1:9090/metrics")
	if err != nil {
		return o
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return o
	}
	if m, err := readMetrics(response.Body); err == nil {
		o.Metrics, o.MetricsOK = m, true
	}
	return o
}

func loadJournal(dir string) (journal, error) {
	j := journal{Records: []observation{}}
	path := filepath.Join(dir, "observations.json")
	fd, err := syscall.Open(path, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, syscall.ENOENT) {
		return j, nil
	}
	if err != nil {
		return j, err
	}
	file := os.NewFile(uintptr(fd), path)
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return j, errors.New("invalid gateway evidence file")
	}
	data, err := io.ReadAll(io.LimitReader(file, evidenceMaxBytes+1))
	if err != nil || len(data) > evidenceMaxBytes {
		return j, errors.New("gateway evidence unavailable")
	}
	if err := json.Unmarshal(data, &j); err != nil || j.Records == nil || len(j.Records) > evidenceLimit || j.Evicted < 0 {
		return journal{}, errors.New("invalid gateway evidence")
	}
	for _, record := range j.Records {
		if record.Source != "" && !commitPattern.MatchString(record.Source) {
			return journal{}, errors.New("invalid source")
		}
		for _, value := range []string{record.Deployment, record.Container, record.Resource} {
			if value != "" {
				if decoded, err := hex.DecodeString(value); err != nil || len(decoded) != 32 {
					return journal{}, errors.New("invalid identity")
				}
			}
		}
		for name, value := range record.Metrics {
			if !metricNames[name] || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 {
				return journal{}, errors.New("invalid metrics")
			}
		}
	}
	return j, nil
}

func saveObservation(dir string, o observation) error {
	// Dedicated volume, never mount OAuth or shell job data into gateway.
	fd, err := syscall.Open(filepath.Join(dir, ".lock"), syscall.O_CREAT|syscall.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return err
	}
	defer syscall.Close(fd)
	var st syscall.Stat_t
	if err := syscall.Fstat(fd, &st); err != nil || st.Mode & syscall.S_IFMT != syscall.S_IFREG || st.Nlink != 1 {
		return errors.New("invalid evidence lock")
	}
	if err := syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return err
	}
	j, err := loadJournal(dir)
	if err != nil {
		return err
	}
	if n := len(j.Records); n > 0 {
		last := j.Records[n-1]
		last.ObservedAt = o.ObservedAt
		if reflect.DeepEqual(last, o) {
			return nil
		}
	}
	j.Records = append(j.Records, o)
	if len(j.Records) > evidenceLimit {
		j.Records = j.Records[1:]
		j.Evicted++
	}
	raw, err := json.Marshal(j)
	if err != nil || len(raw) > evidenceMaxBytes {
		return errors.New("gateway evidence exceeds bound")
	}
	tmp, err := os.CreateTemp(dir, ".evidence-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if _, err = tmp.Write(raw); err == nil {
		err = tmp.Sync()
	}
	closeErr := tmp.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	return os.Rename(tmp.Name(), filepath.Join(dir, "observations.json"))
}

func printEvidence(dir string) error {
	j, err := loadJournal(dir)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(struct {
		Contract string `json:"contract"`
		Scope string `json:"scope"`
		CoverageComplete bool `json:"coverage_complete"`
		journal
	}{"registry.gateway-evidence.v1", "sampled_gateway_readiness_and_counters", false, j})
}
