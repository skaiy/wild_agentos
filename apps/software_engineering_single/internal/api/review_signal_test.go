package api

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
)

// All unexpected client methods (in particular SignalWithStartWorkflow) panic.
type failingReviewSignal struct {
	client.Client
	err   error
	calls int
}

func (f *failingReviewSignal) SignalWorkflow(_ context.Context, workflowID, runID, name string, signal interface{}) error {
	if workflowID != "wf" || runID != "original" || name != "human-review-signal" {
		panic("signal target changed")
	}
	f.calls++
	return f.err
}
func TestFailedReviewSignalNeverStartsReplacement(t *testing.T) {
	for _, tc := range []struct {
		err    error
		status int
	}{
		{serviceerror.NewNotFound("gone"), http.StatusNotFound},
		{serviceerror.NewFailedPrecondition("closed"), http.StatusConflict},
		{errors.New("unknown result"), http.StatusBadGateway},
	} {
		temporal := &failingReviewSignal{err: tc.err}
		svc := Service{TemporalClient: temporal}
		rec := httptest.NewRecorder()
		ctx, _ := gin.CreateTestContext(rec)
		ctx.Request = httptest.NewRequest(http.MethodPost, "/review", strings.NewReader(`{"task_id":"t","stage_id":"s","reviewer":"r","workflow_id":"wf","run_id":"original","approved":true}`))
		ctx.Request.Header.Set("Content-Type", "application/json")
		svc.SubmitReview(ctx)
		if rec.Code != tc.status || temporal.calls != 1 {
			t.Fatalf("status=%d calls=%d", rec.Code, temporal.calls)
		}
	}
}
