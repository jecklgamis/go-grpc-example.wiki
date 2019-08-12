### The gRPC Interface Definition (Protocol Buffer)

`pkg/kvstore/kvstore.proto`
```
syntax = "proto3";
package kvstore;

message Key {
    string key = 1;
}

message Value {
    string value = 1;
}

message KeyValue {
    string key = 1;
    string value = 2;
}

message Error {
    string error = 1;
}

message Empty {
}


service KeyValueStore {
    rpc Get (Key) returns (Value) {
    }
    rpc Put (KeyValue) returns (Empty) {
    }
}
```
## The Server Impl
```
package server

import (
	"context"
	"fmt"
	pb "github.com/jecklgamis/grpc-go-example/pkg/kvstore"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"log"
	"net"
)

type keyValueStoreServer struct {
	store map[string]string
}

var server = &keyValueStoreServer{store: make(map[string]string)}

func (server *keyValueStoreServer) Get(ctx context.Context, key *pb.Key) (*pb.Value, error) {
	if key == nil {
		return nil, status.Errorf(codes.InvalidArgument, "Invalid key")
	}
	value := server.store[key.Key]
	log.Printf("GET key=%v, value=%v\n", key.Key, value)
	return &pb.Value{Value: value}, nil
}

func (server *keyValueStoreServer) Put(ctx context.Context, kv *pb.KeyValue) (*pb.Empty, error) {
	if kv == nil {
		log.Printf("kv is nil")
		return &pb.Empty{}, nil
	}
	log.Printf("PUT key=%v, value=%v\n", kv.Key, kv.Value)
	server.store[kv.Key] = kv.Value
	return &pb.Empty{}, nil
}

func Start(port int) {
	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}
	grpcServer := grpc.NewServer()
	pb.RegisterKeyValueStoreServer(grpcServer, server)
	log.Println("Started server on port", port)
	if err = grpcServer.Serve(listener); err != nil {
		log.Fatalf("Unable to start server: %v", err)
	}
}
```

## The Gateway Impl
```
package gateway

import (
	"context"
	"fmt"
	"github.com/grpc-ecosystem/grpc-gateway/runtime"
	"github.com/jecklgamis/grpc-go-example/pkg/kvstore"
	"google.golang.org/grpc"
	"log"
	"net/http"
)

func Start(port int, grpcServerAddr string) {
	log.Println("Using gRPC server on", grpcServerAddr)
	ctx := context.Background()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	mux := runtime.NewServeMux()
	opts := []grpc.DialOption{grpc.WithInsecure()}
	err := kvstore.RegisterKeyValueStoreHandlerFromEndpoint(ctx, mux, grpcServerAddr, opts)
	if err != nil {
		log.Fatal("Unable to register handler to multiplexer", err)
	}
	log.Println("Started gateway on port", port)
	if err := http.ListenAndServe(fmt.Sprintf(":%d", port), mux); err != nil {
		log.Fatal("Unable to start gateway", err)
	}
}
```

## The Client Impl
```
package client

import (
	"context"
	"flag"
	pb "github.com/jecklgamis/grpc-go-example/pkg/kvstore"
	"google.golang.org/grpc"
	"log"
	"time"
)

type keyValueStoreClient struct {
	grpcClient pb.KeyValueStoreClient
}

func New(serverAddr string) *keyValueStoreClient {
	flag.Parse()
	var opts []grpc.DialOption
	opts = append(opts, grpc.WithInsecure())
	log.Println("Connecting to", serverAddr)
	conn, err := grpc.Dial(serverAddr, opts...)
	if err != nil {
		log.Fatalf("Failed to dial: %v", err)
	}
	grpcClient := pb.NewKeyValueStoreClient(conn)
	client := &keyValueStoreClient{grpcClient}
	return client

}

func (client *keyValueStoreClient) Get(key string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	response, err := client.grpcClient.Get(ctx, &pb.Key{Key: key})
	if err != nil {
		log.Println("GET failed with", err)
		return "", err
	}
	log.Printf("GET ok %v:%v", key, response.Value)
	return response.Value, nil
}

func (client *keyValueStoreClient) Put(key string, value string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	kv := &pb.KeyValue{Key: key, Value: value}
	_, err := client.grpcClient.Put(ctx, kv)
	if err != nil {
		log.Println("PUT failed with", err)
		return err
	}
	log.Printf("PUT ok %v:%v", key, value)
	return nil
}

```