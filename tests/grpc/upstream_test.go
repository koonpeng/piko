//go:build system

package grpc

import (
	"context"
	"net"
	"net/url"
	"testing"

	"github.com/andydunstall/piko/client"
	"github.com/andydunstall/piko/pikotest/cluster"
	"github.com/go-jose/go-jose/v4/testutils/assert"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	pb "google.golang.org/grpc/examples/helloworld/helloworld"
	"google.golang.org/grpc/metadata"
)

// server is used to implement helloworld.GreeterServer.
type server struct {
	pb.UnimplementedGreeterServer
}

// SayHello implements helloworld.GreeterServer
func (s *server) SayHello(_ context.Context, in *pb.HelloRequest) (*pb.HelloReply, error) {
	return &pb.HelloReply{Message: "Hello " + in.GetName()}, nil
}

// TestUpstream_ListenAndForward tests forwarding incoming connections to a
// local GRPC server.
func TestUpstream_ListenAndForward(t *testing.T) {
	node := cluster.NewNode(cluster.WithH2C(true))
	node.Start()
	defer node.Stop()

	s := grpc.NewServer()
	pb.RegisterGreeterServer(s, &server{})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	assert.NoError(t, err)
	go s.Serve(lis)
	defer s.Stop()

	// Add upstream listener with a HTTP server returning 200.

	upstream := client.Upstream{
		URL: &url.URL{
			Scheme: "http",
			Host:   node.UpstreamAddr(),
		},
	}

	forwarder, err := upstream.ListenAndForward(
		context.Background(), "my-endpoint", lis.Addr().String(),
	)
	assert.NoError(t, err)

	// Send requests to the upstream via Piko.

	md := metadata.Pairs("x-piko-endpoint", "my-endpoint")
	ctx := metadata.NewOutgoingContext(context.Background(), md)
	conn, err := grpc.NewClient(node.ProxyAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	c := pb.NewGreeterClient(conn)
	_, err = c.SayHello(ctx, &pb.HelloRequest{Name: "world"})
	assert.NoError(t, err)

	assert.NoError(t, forwarder.Close())
	assert.NoError(t, forwarder.Wait())
}
