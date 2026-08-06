package servicesvc

import (
	"encoding/json"
	"fmt"
)

// readinessFromSchedules computes a Service's readiness from the number of
// active route schedules. It must be the single source of truth for the
// "Needs action" experience in every client.
func readinessFromSchedules(activeCount int) Readiness {
	if activeCount == 0 {
		return Readiness{
			State: "needs_action",
			Reasons: []ReadinessReason{
				{
					Code:   "route_schedule_missing",
					Label:  "Add a route and schedule",
					Action: "manage_route_schedules",
				},
			},
		}
	}
	return Readiness{
		State:   "ready",
		Reasons: []ReadinessReason{},
	}
}

// formatServiceNumber returns the canonical fleet-scoped service number.
func formatServiceNumber(n int64) string {
	return fmt.Sprintf("SVC-%06d", n)
}

// readinessReasonsToJSON serializes readiness reasons for JSONB persistence.
func readinessReasonsToJSON(reasons []ReadinessReason) []byte {
	if reasons == nil {
		return []byte("[]")
	}
	b, err := json.Marshal(reasons)
	if err != nil {
		return []byte("[]")
	}
	return b
}
