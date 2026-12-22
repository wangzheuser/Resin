package egressintel

import (
	"strings"
	"testing"
	"time"

	"github.com/Resinat/Resin/internal/model"
)

func TestDecodeIPQSAndMatch(t *testing.T) {
	limit := 75.0
	for _, tc := range []struct {
		name, body string
		home, low  bool
	}{
		{"residential with recent abuse", `{"success":true,"connection_type":"Residential","fraud_score":10,"recent_abuse":true,"proxy":false,"vpn":false,"tor":false}`, true, false},
		{"datacenter with low reputation score", `{"success":true,"connection_type":"Data Center","fraud_score":0,"recent_abuse":false,"proxy":false,"vpn":false,"tor":false}`, false, true},
		{"unknown score is not zero", `{"success":true,"connection_type":"Residential","recent_abuse":false,"proxy":false,"vpn":false,"tor":false}`, true, false},
		{"missing flag", `{"success":true,"fraud_score":1,"recent_abuse":false,"vpn":false,"tor":false}`, false, false},
		{"score equals cutoff", `{"success":true,"fraud_score":75,"recent_abuse":false,"proxy":false,"vpn":false,"tor":false}`, false, false},
		{"named ISP only", `{"success":true,"connection_type":"ISP","ISP":"Residential Broadband"}`, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			intel, err := decodeIPQS(strings.NewReader(tc.body))
			intel.ExpiresAt = time.Now().Add(time.Hour).Unix()
			if err != nil || intel.Matches(model.EgressFilter{ResidentialOnly: true}) != tc.home ||
				intel.Matches(model.EgressFilter{MaxRiskScore: &limit}) != tc.low ||
				intel.Matches(model.EgressFilter{ResidentialOnly: true, MaxRiskScore: &limit}) != (tc.home && tc.low) {
				t.Fatalf("classification = %+v, err = %v", intel, err)
			}
		})
	}
	if _, err := decodeIPQS(strings.NewReader(`{"success":false,"fraud_score":0}`)); err == nil {
		t.Fatal("provider failure accepted")
	}
}
