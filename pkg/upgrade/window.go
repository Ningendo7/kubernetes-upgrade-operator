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
	"fmt"
	"slices"
	"time"

	// Built in, so a time zone resolves the same whatever the image carries.
	_ "time/tzdata"

	upgradev1alpha1 "github.com/Ningendo7/kubernetes-upgrade-operator/api/v1alpha1"
)

// Reasons BatchHold gives for holding back a batch.
const (
	DeadlinePassedReason           = "DeadlinePassed"
	OutsideMaintenanceWindowReason = "OutsideMaintenanceWindow"
	InvalidMaintenanceWindowReason = "InvalidMaintenanceWindow"
)

// weekdays maps the API's day names to time's.
var weekdays = map[upgradev1alpha1.Weekday]time.Weekday{
	"Sun": time.Sunday, "Mon": time.Monday, "Tue": time.Tuesday, "Wed": time.Wednesday,
	"Thu": time.Thursday, "Fri": time.Friday, "Sat": time.Saturday,
}

// BatchHold returns why spec's deadline or maintenance window lets no new
// batch of nodes start at now, or "" when one may, and when that next
// changes, or the zero time when only an edit to spec can change it.
func BatchHold(spec *upgradev1alpha1.KubernetesUpgradeSpec, now time.Time) (reason, why string, next time.Time) {
	if spec.Deadline != nil && !now.Before(spec.Deadline.Time) {
		return DeadlinePassedReason, fmt.Sprintf("the deadline, %s, has passed; move or remove spec.deadline "+
			"to carry on", spec.Deadline.UTC().Format(time.RFC3339)), time.Time{}
	}
	if spec.Deadline != nil {
		next = spec.Deadline.Time
	}
	if spec.MaintenanceWindow == nil {
		return "", "", next
	}

	inside, change, err := windowState(spec.MaintenanceWindow, now)
	if err != nil {
		return InvalidMaintenanceWindowReason, fmt.Sprintf("spec.maintenanceWindow is not valid: %v", err), time.Time{}
	}
	if next.IsZero() || change.Before(next) {
		next = change
	}
	if inside {
		return "", "", next
	}
	return OutsideMaintenanceWindowReason, fmt.Sprintf("the time is outside spec.maintenanceWindow; the next window "+
		"opens at %s", change.Format(time.RFC3339)), next
}

// ValidateMaintenanceWindow reports what in w cannot be used, which its
// schema cannot check: a time zone the time zone database does not have.
func ValidateMaintenanceWindow(w *upgradev1alpha1.MaintenanceWindow) error {
	if w == nil {
		return nil
	}
	_, _, err := windowState(w, time.Now())
	return err
}

// windowState reports whether now is inside one of w's windows, and when
// that changes: when the window it is in closes, or when the next opens.
// Windows that overlap or touch are looked at again when the first closes.
func windowState(w *upgradev1alpha1.MaintenanceWindow, now time.Time) (inside bool, change time.Time, err error) {
	zone := w.TimeZone
	if zone == "" {
		zone = "UTC"
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		return false, time.Time{}, fmt.Errorf("timeZone %q: %w", zone, err)
	}
	t := now.In(loc)

	var closes, opens time.Time
	// A window lasts at most a week, so one that opened up to 8 days ago may
	// still be open, and every day of the week comes within 8 days.
	for offset := -8; offset <= 8; offset++ {
		day := time.Date(t.Year(), t.Month(), t.Day()+offset, 0, 0, 0, 0, loc)
		for _, win := range w.Windows {
			if !slices.ContainsFunc(win.Days, func(d upgradev1alpha1.Weekday) bool {
				return weekdays[d] == day.Weekday()
			}) {
				continue
			}
			at, err := time.ParseInLocation("15:04", win.Start, loc)
			if err != nil {
				return false, time.Time{}, fmt.Errorf("start %q: %w", win.Start, err)
			}
			start := time.Date(day.Year(), day.Month(), day.Day(), at.Hour(), at.Minute(), 0, 0, loc)
			end := start.Add(time.Duration(win.DurationMinutes) * time.Minute)
			switch {
			case !t.Before(start) && t.Before(end):
				if end.After(closes) {
					closes = end
				}
			case start.After(t):
				if opens.IsZero() || start.Before(opens) {
					opens = start
				}
			}
		}
	}
	if !closes.IsZero() {
		return true, closes, nil
	}
	return false, opens, nil
}
