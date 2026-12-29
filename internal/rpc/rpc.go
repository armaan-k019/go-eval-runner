// Package rpc holds the gRPC client settings shared by everything that talks
// to the coordinator.
package rpc

import (
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// MaxMessageBytes bounds one gRPC message in either direction. A whole suite
// arrives in one SubmitRun, and one LeaseJobs response carries a payload for
// every free worker slot, so gRPC's 4 MB receive default is too small.
const MaxMessageBytes = 256 << 20

// Dial returns a plaintext client connection to the coordinator at addr.
func Dial(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(MaxMessageBytes), grpc.MaxCallRecvMsgSize(MaxMessageBytes)))
}
