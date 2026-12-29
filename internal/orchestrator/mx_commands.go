package orchestrator

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"craft.lomia.uk/CarbonC/deardev/internal/ipc"
	"craft.lomia.uk/CarbonC/deardev/internal/matrix"
	"craft.lomia.uk/CarbonC/deardev/internal/store"
)

func (o *Orchestrator) mxRelationRef(ctx context.Context, roomID, eventID string) (*store.MatrixRef, error) {
	if eventID == "" {
		return nil, nil
	}
	ref, err := o.store.GetMatrixRef(ctx, roomID, eventID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return ref, err
}

func (o *Orchestrator) handleMXThreadCommand(ctx context.Context, c store.MXConnection, msg matrix.IncomingMessage) (reaction, notice string, err error) {
	cmd, _ := msg.CommandInContext(true, false)
	switch cmd.Kind {
	case matrix.CmdTask, matrix.CmdDisconnect, matrix.CmdShutdown:
		if cmd.Target != "" {
			id, ok := parseMXShortID(cmd.Target)
			if !ok || id != c.ShortID {
				return "❌", "Target does not match the connection in this thread.", nil
			}
		}
	}

	var plain, html string
	switch cmd.Kind {
	case matrix.CmdStatus:
		status, err := o.Status(ctx)
		if err != nil {
			return "❌", "Could not read deardev status.", nil
		}
		plain, html = formatStatusMessage(status)
	case matrix.CmdTask:
		plain, html = formatMXConnectionDetail(o.mxSummary(c))
	case matrix.CmdDisconnect:
		if _, err := o.mxClose(ctx, c, "🔒"); err != nil {
			return "❌", "Could not close this connection. Please retry.", nil
		}
		return "🔒", "", nil
	case matrix.CmdHelp:
		plain, html = matrix.HelpText()
	case matrix.CmdShutdown:
		if cmd.ShutdownForce {
			return "❌", "Forced shutdown is unavailable in connection threads.", nil
		}
		source := "matrix:" + msg.Sender
		if cmd.ShutdownCancel {
			res, err := o.executeMatrixShutdown(ctx, func() (*ipc.ShutdownResponse, error) {
				return o.Shutdown(ctx, ipc.ShutdownRequest{Cancel: true, Source: source})
			})
			if err != nil {
				return "", "", err
			}
			return "", "⏻ " + res.Message, nil
		}
		if cmd.ShutdownNow || cmd.ShutdownWhenIdle {
			return "❌", "Immediate and global idle shutdown are unavailable in connection threads. Use !shutdown to arm this connection.", nil
		}
		res, err := o.executeMatrixShutdown(ctx, func() (*ipc.ShutdownResponse, error) {
			return o.armMXShutdown(c, mxShutdownIntent{cancelGen: o.power.CancelGen(), source: source}), nil
		})
		if err != nil {
			return "", "", err
		}
		if !res.Accepted {
			return "❌", res.Message, nil
		}
		return "", "⏻ " + res.Message, nil
	case matrix.CmdRun, matrix.CmdNew, matrix.CmdIssue, matrix.CmdLogs, matrix.CmdSteer, matrix.CmdFresh, matrix.CmdStop, matrix.CmdClean:
		return "❌", "This command is only available for managed tasks.", nil
	default:
		if cmd.Error == "" {
			cmd.Error = "Unknown command."
		}
		return "❌", cmd.Error + "\nSend !help to see available commands.", nil
	}

	sendCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	eventID, err := o.matrix.SendInThread(matrixCommandReply(sendCtx), c.ThreadID, msg.EventID, plain, html)
	if err == nil && eventID != "" {
		err = o.store.SaveMatrixRef(ctx, c.RoomID, eventID, mxRef, c.ID)
	}
	return "", "", err
}
