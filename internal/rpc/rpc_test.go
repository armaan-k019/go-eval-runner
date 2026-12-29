package rpc

import (
	"bytes"
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"

	pb "github.com/armaan-k019/go-eval-runner/gen/evalrunnerv1"
)

type bigLease struct {
	pb.UnimplementedCoordinatorServer
}

func (bigLease) LeaseJobs(context.Context, *pb.LeaseJobsRequest) (*pb.LeaseJobsResponse, error) {
	job := &pb.Job{PayloadJson: bytes.Repeat([]byte("x"), 1<<20)}
	return &pb.LeaseJobsResponse{Jobs: []*pb.Job{job, job, job, job, job, job}}, nil
}

// Six leased jobs with 1 MB payloads exceed gRPC's 4 MB receive default. If
// the client rejects the response, those jobs are leased to nobody.
func TestDialAcceptsLargeLeaseResponse(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer(grpc.MaxRecvMsgSize(MaxMessageBytes))
	pb.RegisterCoordinatorServer(g, bigLease{})
	go g.Serve(lis)
	defer g.Stop()
	conn, err := Dial(lis.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	resp, err := pb.NewCoordinatorClient(conn).LeaseJobs(context.Background(), &pb.LeaseJobsRequest{WorkerId: "w", MaxJobs: 6})
	if err != nil || len(resp.Jobs) != 6 {
		t.Fatalf("lease: %v", err)
	}
}
