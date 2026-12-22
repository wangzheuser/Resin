package egressintel

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/Resinat/Resin/internal/model"
	"github.com/Resinat/Resin/internal/netutil"
	"github.com/oschwald/maxminddb-golang"
)

const (
	openASNRelease = "https://github.com/openasn/openasn/releases/download/latest/"
	torMirrorAPI   = "https://api.github.com/repos/SecOps-Institute/Tor-IP-Addresses/"
)

type publicFeed struct {
	name, url string
	ttl       time.Duration
}

var publicFeeds = [...]publicFeed{
	{"openasn", openASNRelease + "openasn.mmdb", 14 * 24 * time.Hour},
	{"aws", "https://ip-ranges.amazonaws.com/ip-ranges.json", 7 * 24 * time.Hour},
	{"gcp", "https://www.gstatic.com/ipranges/cloud.json", 7 * 24 * time.Hour},
	{"tor", "https://check.torproject.org/torbulkexitlist", 48 * time.Hour},
	{"drop4", "https://www.spamhaus.org/drop/drop_v4.json", 7 * 24 * time.Hour},
	{"drop6", "https://www.spamhaus.org/drop/drop_v6.json", 7 * 24 * time.Hour},
}

type publicSnapshot struct {
	at       time.Time
	built    time.Time
	db       *maxminddb.Reader
	byBits   [2][]int
	prefixes map[netip.Prefix]struct{}
}

func family(ip netip.Addr) int {
	if ip.Is4() {
		return 0
	}
	return 1
}

func (s publicSnapshot) contains(ip netip.Addr) bool {
	for _, bits := range s.byBits[family(ip)] {
		if _, ok := s.prefixes[netip.PrefixFrom(ip, bits).Masked()]; ok {
			return true
		}
	}
	return false
}

type PublicData struct {
	dir       string
	download  netutil.Downloader
	mu        sync.RWMutex
	snapshots map[string]publicSnapshot
	lastError map[string]string
}

type PublicSourceStatus struct {
	UpdateFailureKind string `json:"update_failure_kind,omitempty"`
	Source            string `json:"source"`
	FetchedAt         int64  `json:"fetched_at,omitempty"`
	DataAt            int64  `json:"data_at,omitempty"`
	ExpiresAt         int64  `json:"expires_at,omitempty"`
	IPv4              bool   `json:"ipv4"`
	IPv6              bool   `json:"ipv6"`
	State             string `json:"state"`
	UpdateFailed      bool   `json:"update_failed,omitempty"`
}

func NewPublicData(cacheDir string, download netutil.Downloader) *PublicData {
	data := &PublicData{
		dir: filepath.Join(cacheDir, "public-egress"), download: download,
		snapshots: make(map[string]publicSnapshot), lastError: make(map[string]string),
	}
	for _, feed := range publicFeeds {
		path := filepath.Join(data.dir, feed.name)
		if stat, err := os.Stat(path); err == nil && stat.Size() <= 16<<20 {
			if raw, err := os.ReadFile(path); err == nil {
				if snapshot, err := decodePublicFeed(feed.name, raw, stat.ModTime()); err == nil {
					data.snapshots[feed.name] = snapshot
				}
			}
		}
	}
	return data
}

func snapshotExpiry(feed publicFeed, snapshot publicSnapshot) time.Time {
	return snapshot.built.Add(feed.ttl)
}

func (d *PublicData) Status() []PublicSourceStatus {
	var rows []PublicSourceStatus
	d.mu.RLock()
	defer d.mu.RUnlock()
	now := time.Now()
	for _, feed := range publicFeeds {
		row := PublicSourceStatus{Source: feed.name, State: "missing", UpdateFailed: d.lastError[feed.name] != "", UpdateFailureKind: d.lastError[feed.name]}
		if snapshot, ok := d.snapshots[feed.name]; ok {
			expires := snapshotExpiry(feed, snapshot)
			row.FetchedAt, row.ExpiresAt = snapshot.at.Unix(), expires.Unix()
			row.DataAt = snapshot.built.Unix()
			row.IPv4 = snapshot.db != nil || len(snapshot.byBits[0]) > 0
			row.IPv6 = (snapshot.db != nil && snapshot.db.Metadata.IPVersion == 6) || len(snapshot.byBits[1]) > 0
			row.State = "ready"
			if !now.Before(expires) {
				row.State = "expired"
			}
		}
		rows = append(rows, row)
	}
	return rows
}

func (d *PublicData) lookup(ip netip.Addr) *model.PublicEgressEvidence {
	if !isPublicIP(ip) {
		return nil
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	result := &model.PublicEgressEvidence{}
	if len(d.snapshots) == 0 {
		return nil
	}
	now := time.Now()
	var networkUntil, cloudsUntil, listsUntil time.Time
	clouds, lists := 0, 0
	for _, feed := range publicFeeds {
		snapshot, ok := d.snapshots[feed.name]
		if !ok {
			continue
		}
		until := snapshotExpiry(feed, snapshot)
		if snapshot.db != nil {
			var record struct {
				Verdict string `maxminddb:"core_verdict"`
				Role    string `maxminddb:"network_role"`
				ASN     uint32 `maxminddb:"asn"`
			}
			if err := snapshot.db.Lookup(net.IP(ip.AsSlice()), &record); err == nil && record.Verdict != "" {
				result.Network, result.ASN = record.Verdict, record.ASN
				result.NetworkBuild = int64(snapshot.db.Metadata.BuildEpoch)
				if record.Verdict == "residential_isp" && (record.Role != "access_provider" || record.ASN == 0) {
					result.Network = "unknown"
				}
				if now.Before(until) {
					networkUntil = until
					if record.Verdict == "vpn" || record.Verdict == "hosting" || record.Verdict == "enterprise_gateway" {
						result.Hits = append(result.Hits, "openasn:"+record.Verdict)
					}
				}
			}
			continue
		}
		if !now.Before(until) || len(snapshot.byBits[family(ip)]) == 0 {
			continue
		}
		if snapshot.contains(ip) {
			result.Hits = append(result.Hits, feed.name)
		}
		if feed.name == "aws" || feed.name == "gcp" {
			clouds++
			cloudsUntil = earliest(cloudsUntil, until)
		}
		lists++
		listsUntil = earliest(listsUntil, until)
	}
	if clouds == 2 && !networkUntil.IsZero() {
		result.CandidateUntil = earliest(cloudsUntil, networkUntil).Unix()
	}
	if lists == 4 && clouds == 2 {
		result.ListsUntil = listsUntil.Unix()
	}
	return result
}

func earliest(first, second time.Time) time.Time {
	if first.IsZero() || second.Before(first) {
		return second
	}
	return first
}

func (d *PublicData) run(ctx context.Context) {
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		var workers sync.WaitGroup
		for _, feed := range publicFeeds {
			workers.Go(func() {
				attempt, cancel := context.WithTimeout(ctx, 90*time.Second)
				defer cancel()
				err := d.update(attempt, feed)
				d.mu.Lock()
				if err == nil {
					delete(d.lastError, feed.name)
				} else if ctx.Err() == nil {
					kind := publicFailureKind(err)
					d.lastError[feed.name] = kind
					log.Printf("[public-egress] %s update failure: %s", feed.name, kind)
				}
				d.mu.Unlock()
			})
		}
		workers.Wait()
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Only bounded categories go to the API and logs, never download URLs.
var (
	errFeedDownload  = errors.New("download")
	errFeedIntegrity = errors.New("checksum")
	errFeedFormat    = errors.New("format")
	errFeedExpired   = errors.New("stale")
)

func publicFailureKind(err error) string {
	for _, kind := range []error{errFeedDownload, errFeedIntegrity, errFeedFormat, errFeedExpired} {
		if errors.Is(err, kind) {
			return kind.Error()
		}
	}
	return "storage"
}

func (d *PublicData) update(ctx context.Context, feed publicFeed) error {
	at := time.Now()
	var raw []byte
	var err error
	if feed.name == "tor" {
		raw, at, err = d.downloadTor(ctx)
	} else {
		raw, err = d.download.Download(ctx, feed.url)
	}
	if err != nil {
		return errors.Join(errFeedDownload, err)
	}
	if feed.name == "openasn" {
		checksums, err := d.download.Download(ctx, openASNRelease+"SHA256SUMS")
		if err != nil {
			return errors.Join(errFeedDownload, err)
		}
		sum := sha256.Sum256(raw)
		want := hex.EncodeToString(sum[:]) + "  openasn.mmdb"
		if !strings.Contains("\n"+string(checksums)+"\n", "\n"+want+"\n") {
			return errFeedIntegrity
		}
	}
	snapshot, err := decodePublicFeed(feed.name, raw, at)
	if err != nil {
		return errors.Join(errFeedFormat, err)
	}
	if !time.Now().Before(snapshotExpiry(feed, snapshot)) {
		return errFeedExpired
	}
	if err := os.MkdirAll(d.dir, 0o700); err != nil {
		return err
	}
	file, err := os.CreateTemp(d.dir, feed.name+"-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	_, writeErr := file.Write(raw)
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return err
	}
	if err := os.Chtimes(file.Name(), at, at); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if old, ok := d.snapshots[feed.name]; ok {
		if snapshotExpiry(feed, snapshot).Before(snapshotExpiry(feed, old)) {
			return errFeedExpired
		}
		if feed.name == "tor" && len(old.byBits[1]) > 0 && len(snapshot.byBits[1]) == 0 && time.Now().Before(snapshotExpiry(feed, old)) {
			return errFeedFormat
		}
	}
	if err := os.Rename(file.Name(), filepath.Join(d.dir, feed.name)); err != nil {
		return err
	}
	d.snapshots[feed.name] = snapshot
	return nil
}

func (d *PublicData) downloadTor(ctx context.Context) ([]byte, time.Time, error) {
	var commits []struct {
		SHA    string
		Commit struct{ Committer struct{ Date time.Time } }
	}
	data, err := d.download.Download(ctx, torMirrorAPI+"commits?path=tor-exit-nodes.lst&per_page=1")
	if err == nil && json.Unmarshal(data, &commits) == nil && len(commits) == 1 {
		commit := commits[0]
		sha, decodeErr := hex.DecodeString(commit.SHA)
		at := commit.Commit.Committer.Date
		if decodeErr == nil && len(sha) == 20 && !at.After(time.Now().Add(time.Hour)) && time.Since(at) < 48*time.Hour {
			data, err = d.download.Download(ctx, torMirrorAPI+"contents/tor-exit-nodes.lst?ref="+commit.SHA)
			var file struct {
				Content  string
				Encoding string
			}
			if err == nil && json.Unmarshal(data, &file) == nil && file.Encoding == "base64" {
				if raw, err := base64.StdEncoding.DecodeString(file.Content); err == nil {
					return raw, at, nil
				}
			}
		}
	}
	data, err = d.download.Download(ctx, "https://check.torproject.org/torbulkexitlist")
	return data, time.Now(), err
}

func decodePublicFeed(name string, raw []byte, at time.Time) (publicSnapshot, error) {
	snapshot := publicSnapshot{at: at, built: at}
	if name == "openasn" {
		db, err := maxminddb.FromBytes(raw)
		if err != nil {
			return snapshot, err
		}
		if db.Metadata.DatabaseType != "OpenASN-Core-v1" || db.Metadata.IPVersion != 6 || db.Metadata.NodeCount == 0 ||
			db.Metadata.BuildEpoch == 0 || int64(db.Metadata.BuildEpoch) > time.Now().Add(time.Hour).Unix() {
			return snapshot, errors.New("unexpected OpenASN metadata")
		}
		snapshot.db = db
		snapshot.built = time.Unix(int64(db.Metadata.BuildEpoch), 0)
		return snapshot, nil
	}
	var entries []string
	switch name {
	case "aws", "gcp":
		var cloud struct {
			CreateDate   string `json:"createDate"`
			CreationTime string `json:"creationTime"`
			Prefixes     []struct {
				AWS string `json:"ip_prefix"`
				V4  string `json:"ipv4Prefix"`
				V6  string `json:"ipv6Prefix"`
			}
			IPv6 []struct {
				Prefix string `json:"ipv6_prefix"`
			} `json:"ipv6_prefixes"`
		}
		if err := json.Unmarshal(raw, &cloud); err != nil {
			return snapshot, err
		}
		var err error
		if name == "aws" {
			snapshot.built, err = time.Parse("2006-01-02-15-04-05", cloud.CreateDate)
		} else {
			snapshot.built, err = time.Parse(time.RFC3339, cloud.CreationTime)
			if err != nil {
				snapshot.built, err = time.Parse("2006-01-02T15:04:05", cloud.CreationTime)
			}
		}
		if err != nil {
			return snapshot, errors.New("invalid cloud feed version")
		}
		for _, prefix := range cloud.Prefixes {
			for _, value := range []string{prefix.AWS, prefix.V4, prefix.V6} {
				if value != "" {
					entries = append(entries, value)
				}
			}
		}
		for _, prefix := range cloud.IPv6 {
			entries = append(entries, prefix.Prefix)
		}
	case "drop4", "drop6":
		decoder := json.NewDecoder(bytes.NewReader(raw))
		metadata := false
		for {
			var row struct {
				CIDR      string
				Type      string
				Timestamp int64
				Records   int
			}
			err := decoder.Decode(&row)
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				return snapshot, err
			}
			if metadata {
				return snapshot, errors.New("unexpected entry after DROP metadata")
			}
			if row.CIDR != "" {
				entries = append(entries, row.CIDR)
			} else if row.Type == "metadata" && row.Records == len(entries) && row.Timestamp > 0 {
				snapshot.built = time.Unix(row.Timestamp, 0)
				metadata = true
			} else {
				return snapshot, errors.New("invalid DROP entry")
			}
		}
		if !metadata {
			return snapshot, errors.New("missing DROP metadata")
		}
	case "tor":
		for _, line := range strings.Fields(string(raw)) {
			ip, err := netip.ParseAddr(line)
			if err != nil || !isPublicIP(ip.Unmap()) {
				return snapshot, errors.New("invalid Tor exit address")
			}
			ip = ip.Unmap()
			entries = append(entries, netip.PrefixFrom(ip, ip.BitLen()).String())
		}
	default:
		return snapshot, fmt.Errorf("unknown public feed %s", name)
	}
	if snapshot.built.After(time.Now().Add(time.Hour)) {
		return snapshot, errors.New("public feed timestamp is in the future")
	}
	snapshot.prefixes = make(map[netip.Prefix]struct{}, len(entries))
	var seen [2][129]bool
	for _, entry := range entries {
		prefix, err := netip.ParsePrefix(entry)
		if err != nil || prefix.Bits() == 0 || !isPublicIP(prefix.Addr()) ||
			(name == "drop4" && !prefix.Addr().Is4()) || (name == "drop6" && !prefix.Addr().Is6()) {
			return snapshot, errors.New("invalid public network prefix")
		}
		snapshot.prefixes[prefix.Masked()] = struct{}{}
		index, bits := family(prefix.Addr()), prefix.Bits()
		if !seen[index][bits] {
			seen[index][bits] = true
			snapshot.byBits[index] = append(snapshot.byBits[index], bits)
		}
	}
	if len(entries) == 0 || ((name == "aws" || name == "gcp") && (len(snapshot.byBits[0]) == 0 || len(snapshot.byBits[1]) == 0)) {
		return snapshot, errors.New("empty or incomplete public feed")
	}
	return snapshot, nil
}
