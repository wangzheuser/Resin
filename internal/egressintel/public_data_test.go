package egressintel

import (
	"context"
	"fmt"
	"net/netip"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
)

type testPublicDownload func(context.Context, string) ([]byte, error)

func (download testPublicDownload) Download(ctx context.Context, url string) ([]byte, error) {
	return download(ctx, url)
}

func TestPublicFeedsRequireEvidenceForEachIPFamily(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	aws := fmt.Sprintf(`{"createDate":%q,"prefixes":[{"ip_prefix":"1.1.1.0/24"}],"ipv6_prefixes":[{"ipv6_prefix":"2606:4700::/32"}]}`, now.Format("2006-01-02-15-04-05"))
	gcp := fmt.Sprintf(`{"creationTime":%q,"prefixes":[{"ipv4Prefix":"8.8.8.0/24"},{"ipv6Prefix":"2001:4860::/32"}]}`, now.Format("2006-01-02T15:04:05.000000"))
	drop := func(prefix string, count int) string {
		return fmt.Sprintf(`{"cidr":%q}
{"type":"metadata","records":%d,"timestamp":%d}`, prefix, count, now.Unix())
	}
	data := NewPublicData(t.TempDir(), nil)
	for name, raw := range map[string]string{"aws": aws, "gcp": gcp, "tor": "5.5.5.5\n", "drop4": drop("6.6.6.0/24", 1), "drop6": drop("2001:db8::/32", 1)} {
		snapshot, err := decodePublicFeed(name, []byte(raw), now)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		data.snapshots[name] = snapshot
	}
	filter := model.EgressFilter{PublicListsClear: true}
	for _, item := range []struct {
		ip      string
		allowed bool
	}{
		{"9.9.9.9", true}, {"::ffff:9.9.9.9", true}, {"1.1.1.1", false},
		{"5.5.5.5", false}, {"6.6.6.6", false}, {"2600::1", false},
	} {
		evidence := data.lookup(netip.MustParseAddr(item.ip).Unmap())
		if (model.EgressIntel{Public: evidence}).Matches(filter) != item.allowed {
			t.Errorf("%s: %+v", item.ip, evidence)
		}
		if (model.EgressIntel{Public: evidence}).Matches(model.EgressFilter{ResidentialCandidate: true}) {
			t.Errorf("%s admitted without OpenASN", item.ip)
		}
	}
	expired := data.snapshots["tor"]
	expired.built = now.Add(-49 * time.Hour)
	data.snapshots["tor"] = expired
	if (model.EgressIntel{Public: data.lookup(netip.MustParseAddr("9.9.9.9"))}).Matches(filter) {
		t.Fatal("expired feed treated as a clear result")
	}
	delete(data.snapshots, "drop4")
	if (model.EgressIntel{Public: data.lookup(netip.MustParseAddr("9.9.9.9"))}).Matches(filter) {
		t.Fatal("missing feed treated as a clear result")
	}
	if _, err := decodePublicFeed("drop4", []byte(drop("6.6.6.0/24", 2)), now); err == nil {
		t.Fatal("accepted incomplete DROP snapshot")
	}
}

func TestPublicFeedKeepsSnapshotOnFailure(t *testing.T) {
	wellFormed := true
	now := time.Now().UTC().Truncate(time.Second)
	snapshot := fmt.Sprintf(`{"creationTime":%q,"prefixes":[{"ipv4Prefix":"8.8.8.0/24"},{"ipv6Prefix":"2001:4860::/32"}]}`, now.Format(time.RFC3339))
	download := testPublicDownload(func(context.Context, string) ([]byte, error) {
		if wellFormed {
			return []byte(snapshot), nil
		}
		return []byte("<html>bad gateway</html>"), nil
	})
	dir := t.TempDir()
	data := NewPublicData(dir, download)
	feed := publicFeeds[2]
	if err := data.update(context.Background(), feed); err != nil {
		t.Fatal(err)
	}
	wellFormed = false
	if err := data.update(context.Background(), feed); err == nil {
		t.Fatal("accepted broken replacement")
	}
	reloaded := NewPublicData(dir, download)
	if cache := reloaded.snapshots["gcp"]; !cache.built.Equal(now) || !cache.contains(netip.MustParseAddr("8.8.8.8")) {
		t.Fatal("last good snapshot was not restored")
	}
}

func TestPublicFeedRejectsExpiredBuildAndBadChecksum(t *testing.T) {
	old := time.Now().UTC().Add(-90 * 24 * time.Hour)
	raw := fmt.Sprintf(`{"creationTime":%q,"prefixes":[{"ipv4Prefix":"8.8.8.0/24"},{"ipv6Prefix":"2001:4860::/32"}]}`, old.Format(time.RFC3339))
	d := NewPublicData(t.TempDir(), testPublicDownload(func(context.Context, string) ([]byte, error) { return []byte(raw), nil }))
	for _, tc := range []struct {
		i    int
		want string
	}{{2, "stale"}, {0, "checksum"}} {
		err := d.update(context.Background(), publicFeeds[tc.i])
		if err == nil || publicFailureKind(err) != tc.want {
			t.Fatalf("want %s got %v", tc.want, err)
		}
	}
	if len(d.snapshots) != 0 {
		t.Fatal("invalid data published")
	}
}
