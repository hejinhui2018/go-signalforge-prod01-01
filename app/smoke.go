package app

import (
	"context"
	"fmt"
	"time"

	"signalforge/domain"
)

// smoke.go implements the end-to-end CLI smoke flow. It exercises the full
// lifecycle through the workflow service, drains notifications, and verifies
// recovery, returning a structured report. The command package formats it.

// SmokeResult is the structured outcome of a smoke run.
type SmokeResult struct {
	OrderID          string
	FinalStatus      domain.Status
	EventsAppended   int
	NotifsDelivered  int
	NotifsDead       int
	RecoveredOrders  int
	RecoveredEvents  int
	RecoveredPending int
	Steps            []string
	Duration         time.Duration
	Ok               bool
}

// Smoke runs the full happy-path lifecycle against the runtime:
//
//	open -> assign -> start -> (evidence) -> pause -> resume -> complete
//
// then drains notifications and re-runs recovery to prove the projection and
// queue survived. It uses the runtime's real store, so a file path makes it a
// genuine persistence smoke test; a ":memory:" path makes it a fast unit.
func Smoke(ctx context.Context, rt *Runtime) (SmokeResult, error) {
	start := rt.Service.Clock().Now()
	res := SmokeResult{Ok: true}
	step := func(name string) { res.Steps = append(res.Steps, name) }

	o, err := rt.Service.Open(ctx, "Smoke: gateway GW-7 telemetry loss", "GW-7", "telemetry_stream_down", domain.PriorityHigh)
	if err != nil {
		return smokeFail(res, err)
	}
	res.OrderID = o.ID
	step("open")

	o, err = rt.Service.Assign(ctx, o.ID, "crew-alpha")
	if err != nil {
		return smokeFail(res, err)
	}
	step("assign")

	o, err = rt.Service.Start(ctx, o.ID)
	if err != nil {
		return smokeFail(res, err)
	}
	step("start")

	if _, err := rt.Service.RecordEvidence(ctx, o.ID, "crew-alpha", "reading", "uplink RSSI -98dBm, below threshold", "captured at site"); err != nil {
		return smokeFail(res, err)
	}
	step("evidence")

	if o, err = rt.Service.Pause(ctx, o.ID); err != nil {
		return smokeFail(res, err)
	}
	step("pause")

	if o, err = rt.Service.Resume(ctx, o.ID); err != nil {
		return smokeFail(res, err)
	}
	step("resume")

	if o, err = rt.Service.Complete(ctx, o.ID, "crew-alpha"); err != nil {
		return smokeFail(res, err)
	}
	res.FinalStatus = o.Status
	step("complete")

	// Drain notifications produced by the lifecycle. open/start/resume produce
	// no notifications; assign, pause, resume, evidence, complete do.
	processed, delivered, err := rt.Dispatcher.DrainOnce(ctx)
	if err != nil {
		return smokeFail(res, err)
	}
	res.NotifsDelivered = delivered
	res.EventsAppended = len(res.Steps) // open..complete is 7 events; evidence adds 1 -> 8? recount below
	_ = processed
	step("drain")

	// Verify the journal length and final state directly.
	events, err := rt.Service.AuditTrail(ctx, o.ID)
	if err != nil {
		return smokeFail(res, err)
	}
	res.EventsAppended = len(events)

	// Recovery: prove the projection + pending count reconcile.
	snap, err := rt.Recover(ctx)
	if err != nil {
		return smokeFail(res, err)
	}
	res.RecoveredOrders = snap.OrderCount
	res.RecoveredEvents = snap.EventCount
	res.RecoveredPending = snap.PendingNotifications

	res.Duration = rt.Service.Clock().Now().Sub(start)

	if res.FinalStatus != domain.StatusCompleted {
		res.Ok = false
		return res, fmt.Errorf("smoke: final status %s, want completed", res.FinalStatus)
	}
	if res.RecoveredEvents != res.EventsAppended {
		res.Ok = false
		return res, fmt.Errorf("smoke: recovered %d events, want %d", res.RecoveredEvents, res.EventsAppended)
	}
	if res.RecoveredOrders != 1 {
		res.Ok = false
		return res, fmt.Errorf("smoke: recovered %d orders, want 1", res.RecoveredOrders)
	}
	return res, nil
}

// smokeFail marks the result failed and returns the error.
func smokeFail(res SmokeResult, err error) (SmokeResult, error) {
	res.Ok = false
	return res, err
}
