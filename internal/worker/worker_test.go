package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"

	pb "github.com/armaan-k019/go-eval-runner/gen/evalrunnerv1"
	"github.com/armaan-k019/go-eval-runner/internal/executor"
	"github.com/armaan-k019/go-eval-runner/internal/metrics"
)

// fakeCoord hands out scripted lease responses, then blocks like an idle
// long poll, and records renewals and reports.
type fakeCoord struct {
	pb.CoordinatorClient
	leases chan *pb.LeaseJobsResponse

	mu      sync.Mutex
	renewed []int64
	reports []*pb.ReportResultRequest
}

func (f *fakeCoord) LeaseJobs(ctx context.Context, _ *pb.LeaseJobsRequest, _ ...grpc.CallOption) (*pb.LeaseJobsResponse, error) {
	select {
	case r := <-f.leases:
		return r, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (f *fakeCoord) RenewLeases(_ context.Context, r *pb.RenewLeasesRequest, _ ...grpc.CallOption) (*pb.RenewLeasesResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.renewed = append(f.renewed, r.JobIds...)
	return &pb.RenewLeasesResponse{}, nil
}

func (f *fakeCoord) ReportResults(_ context.Context, r *pb.ReportResultsRequest, _ ...grpc.CallOption) (*pb.ReportResultsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reports = append(f.reports, r.Results...)
	return &pb.ReportResultsResponse{Accepted: make([]bool, len(r.Results))}, nil
}

func (f *fakeCoord) renewals(id int64) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, r := range f.renewed {
		if r == id {
			n++
		}
	}
	return n
}

type execFunc func(ctx context.Context, j executor.Job) (executor.Result, error)

func (execFunc) Name() string { return "fake" }
func (f execFunc) Run(ctx context.Context, j executor.Job) (executor.Result, error) {
	return f(ctx, j)
}

// startWorker runs a worker against f until the test ends.
func startWorker(t *testing.T, f *fakeCoord, conc int, run execFunc) (stop func()) {
	t.Helper()
	reg := executor.Registry{}
	reg.Register(run)
	w := New(Config{ID: "w", Concurrency: conc, BatchReports: true}, f, reg,
		metrics.NewWorker(prometheus.NewRegistry()), slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); w.Run(ctx) }()
	stop = sync.OnceFunc(func() { cancel(); <-done })
	t.Cleanup(stop)
	return stop
}

func job(id int64, attempt int32) *pb.Job {
	return &pb.Job{JobId: id, JobType: "fake", Attempt: attempt}
}

// A coordinator with a lease much shorter than the worker's built-in default
// must see a renewal before the very first lease runs out.
func TestFirstRenewalUsesCoordinatorLease(t *testing.T) {
	f := &fakeCoord{leases: make(chan *pb.LeaseJobsResponse, 1)}
	release := make(chan struct{})
	startWorker(t, f, 1, func(context.Context, executor.Job) (executor.Result, error) {
		<-release
		return executor.Result{Raw: []byte(`{}`)}, nil
	})
	defer close(release)
	const lease = 600 * time.Millisecond
	time.Sleep(20 * time.Millisecond) // the renew loop is already sleeping
	f.leases <- &pb.LeaseJobsResponse{LeaseMs: int32(lease.Milliseconds()), Jobs: []*pb.Job{job(1, 1)}}
	time.Sleep(lease)
	if f.renewals(1) == 0 {
		t.Fatalf("job was not renewed within its %v lease", lease)
	}
}

// When a job's lease expired and the same worker leased it again, the end of
// the old attempt must not stop renewals for the new one.
func TestReleasedJobKeepsRenewing(t *testing.T) {
	f := &fakeCoord{leases: make(chan *pb.LeaseJobsResponse, 2)}
	second := make(chan struct{})
	firstDone := make(chan error, 1)
	startWorker(t, f, 2, func(ctx context.Context, j executor.Job) (executor.Result, error) {
		if j.Attempt == 1 {
			select {
			case <-ctx.Done():
			case <-time.After(200 * time.Millisecond):
			}
			firstDone <- ctx.Err()
			return executor.Result{Raw: []byte(`{}`)}, nil
		}
		<-second
		return executor.Result{Raw: []byte(`{}`)}, nil
	})
	defer close(second)
	f.leases <- &pb.LeaseJobsResponse{LeaseMs: 90, Jobs: []*pb.Job{job(7, 1)}}
	time.Sleep(20 * time.Millisecond)
	f.leases <- &pb.LeaseJobsResponse{LeaseMs: 90, Jobs: []*pb.Job{job(7, 2)}}
	if err := <-firstDone; !errors.Is(err, context.Canceled) {
		t.Errorf("superseded attempt kept running: ctx err %v", err)
	}
	time.Sleep(60 * time.Millisecond) // let a renewal already in progress finish
	before := f.renewals(7)
	time.Sleep(150 * time.Millisecond)
	if f.renewals(7) == before {
		t.Fatal("attempt 2 is running but its lease is no longer renewed")
	}
}

// Error text comes from arbitrary processes. gRPC refuses invalid UTF-8 and
// Postgres refuses NUL, and either would sink the whole report batch.
func TestReportedErrorIsStorableText(t *testing.T) {
	f := &fakeCoord{leases: make(chan *pb.LeaseJobsResponse, 1)}
	stop := startWorker(t, f, 1, func(context.Context, executor.Job) (executor.Result, error) {
		return executor.Result{}, errors.New("caf\xc3 \x00 end")
	})
	f.leases <- &pb.LeaseJobsResponse{LeaseMs: 1000, Jobs: []*pb.Job{job(1, 1)}}
	time.Sleep(50 * time.Millisecond)
	stop()
	if len(f.reports) != 1 {
		t.Fatalf("got %d reports", len(f.reports))
	}
	if e := f.reports[0].Error; !utf8.ValidString(e) || slices.Contains([]byte(e), 0) {
		t.Fatalf("error text not storable: %q", e)
	}
}
