/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package upgrade

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
)

func utc(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func window(zone string, windows ...upgradev1alpha1.TimeWindow) *upgradev1alpha1.MaintenanceWindow {
	return &upgradev1alpha1.MaintenanceWindow{TimeZone: zone, Windows: windows}
}

func opens(start string, d time.Duration, days ...upgradev1alpha1.Weekday) upgradev1alpha1.TimeWindow {
	return upgradev1alpha1.TimeWindow{Days: days, Start: start, DurationMinutes: int32(d / time.Minute)}
}

// 2026-12-14 is a Monday.
func TestBatchHold(t *testing.T) {
	mondayNight := window("", opens("22:00", 4*time.Hour, "Mon"))
	deadline := func(s string) *metav1.Time { return &metav1.Time{Time: utc(s)} }

	tests := []struct {
		name       string
		window     *upgradev1alpha1.MaintenanceWindow
		deadline   *metav1.Time
		now        string
		wantReason string
		wantNext   string
		wantWhy    string
	}{
		{name: "nothing set holds nothing", now: "2026-12-14T12:00:00Z"},
		{name: "a deadline to come holds nothing, until it passes",
			deadline: deadline("2026-12-15T00:00:00Z"), now: "2026-12-14T12:00:00Z",
			wantNext: "2026-12-15T00:00:00Z"},
		{name: "the deadline holds from the moment it is reached",
			deadline: deadline("2026-12-14T12:00:00Z"), now: "2026-12-14T12:00:00Z",
			wantReason: DeadlinePassedReason, wantWhy: "2026-12-14T12:00:00Z"},
		{name: "a passed deadline holds even inside a window",
			window: mondayNight, deadline: deadline("2026-12-14T22:30:00Z"), now: "2026-12-14T23:00:00Z",
			wantReason: DeadlinePassedReason},
		{name: "inside a window until it closes",
			window: mondayNight, now: "2026-12-14T23:00:00Z", wantNext: "2026-12-15T02:00:00Z"},
		{name: "a window that crosses midnight is still open the next day",
			window: mondayNight, now: "2026-12-15T01:59:00Z", wantNext: "2026-12-15T02:00:00Z"},
		{name: "a window is open from its start",
			window: mondayNight, now: "2026-12-14T22:00:00Z", wantNext: "2026-12-15T02:00:00Z"},
		{name: "before a window, until it opens",
			window: mondayNight, now: "2026-12-14T21:59:00Z",
			wantReason: OutsideMaintenanceWindowReason, wantNext: "2026-12-14T22:00:00Z",
			wantWhy: "2026-12-14T22:00:00Z"},
		{name: "a window is closed from its end, until its day comes round again",
			window: mondayNight, now: "2026-12-15T02:00:00Z",
			wantReason: OutsideMaintenanceWindowReason, wantNext: "2026-12-21T22:00:00Z"},
		{name: "a window as long as a week is open the whole week",
			window: window("", opens("23:00", 168*time.Hour, "Mon")), now: "2026-12-21T22:59:00Z",
			wantNext: "2026-12-21T23:00:00Z"},
		{name: "the next of several days",
			window: window("", opens("03:00", time.Hour, "Tue", "Thu")), now: "2026-12-15T04:00:00Z",
			wantReason: OutsideMaintenanceWindowReason, wantNext: "2026-12-17T03:00:00Z"},
		{name: "the earliest of several windows to open",
			window:     window("", opens("03:00", time.Hour, "Fri"), opens("20:00", time.Hour, "Wed")),
			now:        "2026-12-15T04:00:00Z",
			wantReason: OutsideMaintenanceWindowReason, wantNext: "2026-12-16T20:00:00Z"},
		{name: "overlapping windows: open until the later closes",
			window: window("", opens("23:00", time.Hour, "Mon"), opens("22:00", 4*time.Hour, "Mon")),
			now:    "2026-12-14T23:30:00Z", wantNext: "2026-12-15T02:00:00Z"},
		{name: "the window's time zone sets its start",
			window: window("Europe/Berlin", opens("22:00", time.Hour, "Mon")), now: "2026-12-14T21:30:00Z",
			wantNext: "2026-12-14T22:00:00Z"},
		{name: "and its day",
			window: window("Pacific/Auckland", opens("09:00", time.Hour, "Tue")), now: "2026-12-14T20:30:00Z",
			wantNext: "2026-12-14T21:00:00Z"},
		{name: "outside, in the window's time zone",
			window: window("Europe/Berlin", opens("22:00", time.Hour, "Mon")), now: "2026-12-14T22:00:00Z",
			wantReason: OutsideMaintenanceWindowReason, wantNext: "2026-12-21T21:00:00Z"},
		{name: "a window lasts its duration across a clock change",
			window: window("America/New_York", opens("01:00", 3*time.Hour, "Sun")), now: "2026-03-08T08:30:00Z",
			wantNext: "2026-03-08T09:00:00Z"},
		{name: "a deadline before the window opens is the next change",
			window: mondayNight, deadline: deadline("2026-12-14T20:00:00Z"), now: "2026-12-14T12:00:00Z",
			wantReason: OutsideMaintenanceWindowReason, wantNext: "2026-12-14T20:00:00Z"},
		{name: "a deadline after the window opens is not",
			window: mondayNight, deadline: deadline("2026-12-14T23:00:00Z"), now: "2026-12-14T12:00:00Z",
			wantReason: OutsideMaintenanceWindowReason, wantNext: "2026-12-14T22:00:00Z"},
		{name: "a deadline before the window closes is the next change",
			window: mondayNight, deadline: deadline("2026-12-15T01:00:00Z"), now: "2026-12-14T23:00:00Z",
			wantNext: "2026-12-15T01:00:00Z"},
		{name: "a time zone the database does not have",
			window: window("Mars/Olympus_Mons", opens("22:00", time.Hour, "Mon")), now: "2026-12-14T23:00:00Z",
			wantReason: InvalidMaintenanceWindowReason, wantWhy: "Mars/Olympus_Mons"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec := &upgradev1alpha1.KubernetesUpgradeSpec{MaintenanceWindow: tt.window, Deadline: tt.deadline}
			reason, why, next := BatchHold(spec, utc(tt.now))
			if reason != tt.wantReason {
				t.Errorf("reason = %q, want %q (why %q)", reason, tt.wantReason, why)
			}
			if (reason == "") != (why == "") {
				t.Errorf("why = %q with reason %q", why, reason)
			}
			if tt.wantWhy != "" && !strings.Contains(why, tt.wantWhy) {
				t.Errorf("why = %q, want it to mention %q", why, tt.wantWhy)
			}
			var want time.Time
			if tt.wantNext != "" {
				want = utc(tt.wantNext)
			}
			if !next.Equal(want) {
				t.Errorf("next = %s, want %s", next.UTC().Format(time.RFC3339), tt.wantNext)
			}
		})
	}
}

func TestValidateMaintenanceWindow(t *testing.T) {
	if err := ValidateMaintenanceWindow(nil); err != nil {
		t.Errorf("no window: %v", err)
	}
	if err := ValidateMaintenanceWindow(window("Asia/Kolkata", opens("02:00", time.Hour, "Sat"))); err != nil {
		t.Errorf("a known time zone: %v", err)
	}
	if err := ValidateMaintenanceWindow(window("", opens("02:00", time.Hour, "Sat"))); err != nil {
		t.Errorf("no time zone: %v", err)
	}
	if err := ValidateMaintenanceWindow(window("Nowhere/Town", opens("02:00", time.Hour, "Sat"))); err == nil {
		t.Error("an unknown time zone was accepted")
	}
}
