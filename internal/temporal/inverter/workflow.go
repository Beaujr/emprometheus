package inverter

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/beaujr/emprometheus/internal/scheduler"
	"github.com/beaujr/emprometheus/internal/store"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/workflow"
)

const (
	WorkflowId = "inverter"
	TaskQueue  = "inverterqueue"
)

type Inverter struct {
	s  client.ScheduleClient
	pp scheduler.ControllablePowerPlant
	db store.MinimalStore
}

func New(s client.ScheduleClient, db store.MinimalStore, sa scheduler.ControllablePowerPlant) (*Inverter, error) {
	return &Inverter{
		s:  s,
		pp: sa,
		db: db,
	}, nil
}

func (i *Inverter) Start(ctx context.Context) error {
	if err := i.pp.Start(ctx); err != nil {
		return err
	}
	return nil
}

func (i *Inverter) Workflow(ctx workflow.Context, scheduleId, workmodepriority, batteryfirstgridcharge string, soc float64, timestamp string) (string, error) {
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 2},
	}
	ctx = workflow.WithActivityOptions(ctx, ao)
	logger := workflow.GetLogger(ctx)
	logger.Info("Emprometheus workflow started", "workmodepriority", workmodepriority, "batteryfirstgridcharge", batteryfirstgridcharge, "soc", soc)
	t, err := time.Parse(time.RFC3339, timestamp)
	if err != nil {
		return "", err
	}
	// its its been more than five minutes since schedule
	if time.Now().After(t.Add(5 * time.Minute)) {
		return "", errors.New("timed out")
	}
	err = workflow.ExecuteActivity(ctx, i.SaveCurrentSOC, t).Get(ctx, nil)
	if err != nil {
		logger.Warn("failed to save current SOC", slog.String("scheduleId", scheduleId))
	}
	var result string
	err = workflow.ExecuteActivity(ctx, i.ApplyCommandsActivity, workmodepriority, batteryfirstgridcharge, soc, t).Get(ctx, &result)
	if err != nil {
		logger.Error("Activity failed.", "Error", err)
		return "", err
	}
	err = workflow.ExecuteActivity(ctx, i.DeleteScheduleActivity, scheduleId).Get(ctx, nil)
	if err != nil {
		logger.Warn("failed to delete schedule", slog.String("scheduleId", scheduleId))
	}
	logger.Info("workflow completed.", "result", result)
	return result, nil
}

func (i *Inverter) SaveCurrentSOC(ctx context.Context, t time.Time) error {
	currentSoc, err := i.pp.GetCurrentSOC(ctx)
	if err != nil {
		return err
	}

	if err = i.db.SetActualSoc(ctx, t, float64(currentSoc)/100); err != nil {
		return err
	}
	return nil
}

func (i *Inverter) DeleteScheduleActivity(ctx context.Context, scheduleId string) error {
	return i.s.GetHandle(ctx, scheduleId).Delete(ctx)
}

func (i *Inverter) ApplyCommandsActivity(ctx context.Context, workmodepriority, batteryfirstgridcharge string, soc float64, t time.Time) (string, error) {
	timestamp := t.Format(time.RFC3339)
	logger := activity.GetLogger(ctx)
	logger.Info("Activity Args", "workmodepriority", workmodepriority, "batteryfirstgridcharge", batteryfirstgridcharge, "soc", soc, "timestamp", timestamp)
	r, err := i.db.Find(ctx, t)
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) {
			return "", err
		}
		logger.Warn("Unable to find schedule in database", "timestamp", t.Format(time.RFC3339))
	}
	logger.Info("Activity Stored", "workmodepriority", r.WorkMode, "batteryfirstgridcharge", r.GridCharge, "soc", r.TargetSoc, "timestamp", timestamp)
	if err = i.pp.Process(ctx, batteryfirstgridcharge, workmodepriority, int64(soc)); err != nil {
		logger.Error("Processing failed.", "Error", err)
		return "", err
	}

	return fmt.Sprintf("Executed workmodepriority: %s, batteryfirstgridcharge, %s to SOC %f", workmodepriority, batteryfirstgridcharge, soc), nil
}

func (i *Inverter) Activities() []interface{} {
	return []interface{}{i.ApplyCommandsActivity, i.DeleteScheduleActivity, i.SaveCurrentSOC}
}
