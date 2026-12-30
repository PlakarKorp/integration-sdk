package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"

	"github.com/PlakarKorp/integration-sdk"
	"github.com/PlakarKorp/integration-sdk/location"
	conn "github.com/PlakarKorp/integration-sdk/proto"
	proto "github.com/PlakarKorp/integration-sdk/proto/importer"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type importerPluginServer struct {
	constructor    integration.ImporterFn
	instance       instance[integration.Importer]
	flags          location.Flags
	maxconcurrency int
	readers        *conn.HoldingReaders

	proto.UnimplementedImporterServer
}

func (plugin *importerPluginServer) Init(ctx context.Context, req *proto.InitRequest) (*proto.InitResponse, error) {
	if req.Options == nil {
		return nil, status.Error(codes.InvalidArgument, "missing options")
	}

	opts := integration.Options{
		Hostname:        req.Options.Hostname,
		OperatingSystem: req.Options.Os,
		Architecture:    req.Options.Arch,
		CWD:             req.Options.Cwd,
		MaxConcurrency:  max(1, int(req.Options.Maxconcurrency)),
		Excludes:        req.Options.Excludes,
		NoXattr:         req.Options.Noxattr,
		Context:         req.Options.Context,
	}

	imp, err := plugin.instance.init(func() (integration.Importer, error) {
		imp, err := plugin.constructor(ctx, &opts, req.Proto, req.Config)
		if err != nil {
			return nil, err
		}
		plugin.flags = imp.Flags()
		plugin.maxconcurrency = opts.MaxConcurrency
		plugin.readers = conn.NewHoldingReaders()
		return imp, nil
	})
	if err != nil {
		return nil, err
	}

	return &proto.InitResponse{
		Origin: imp.Origin(),
		Type:   imp.Type(),
		Root:   imp.Root(),
		Flags:  uint32(plugin.flags),
	}, nil
}

func (plugin *importerPluginServer) Ping(ctx context.Context, req *proto.PingRequest) (*proto.PingResponse, error) {
	imp, err := plugin.instance.get()
	if err != nil {
		return nil, err
	}
	return nil, imp.Ping(ctx)
}

func (plugin *importerPluginServer) sendRecords(stream grpc.BidiStreamingServer[proto.ImportRequest, proto.ImportResponse], records <-chan *integration.Record) error {
	for record := range records {
		hdr := proto.ImportResponse{
			Record: conn.RecordToProto(record),
		}

		if record.Reader != nil {
			plugin.readers.Track(record)
		}

		if err := stream.Send(&hdr); err != nil {
			return err
		}
	}

	return stream.Send(&proto.ImportResponse{Finished: true})
}

func (plugin *importerPluginServer) receiveResults(stream grpc.BidiStreamingServer[proto.ImportRequest, proto.ImportResponse], results chan<- *integration.Result) error {
	if results != nil {
		defer close(results)
	}

	for {
		res, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = nil
			}
			return err
		}

		result, err := conn.ResultFromProto(res.Result)
		if err != nil {
			return err
		}

		if results != nil {
			results <- result
		}

		if rd := plugin.readers.Get(&result.Record); rd != nil {
			rd.Close()
		}
	}
}

func (plugin *importerPluginServer) Import(stream grpc.BidiStreamingServer[proto.ImportRequest, proto.ImportResponse]) error {
	imp, release, err := plugin.instance.acquire(stream.Context())
	if err != nil {
		return err
	}
	defer release()

	var (
		size    = plugin.maxconcurrency
		records = make(chan *integration.Record, size)

		wg errgroup.Group
	)

	var results chan *integration.Result
	if (plugin.flags & location.FLAG_NEEDACK) != 0 {
		results = make(chan *integration.Result, size)
	}

	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()

	sent := make(chan error, 1)
	go func() {
		sent <- plugin.sendRecords(stream, records)
	}()

	wg.Go(func() error {
		return plugin.receiveResults(stream, results)
	})

	meta, err := imp.Import(ctx, records, results)
	if err != nil {
		return err
	}

	if err := <-sent; err != nil {
		return err
	}

	// The importer may wait for the acks before giving out its
	// metadata, and the client only stops acking after Finished:
	// so the metadata goes in a trailer of its own.
	trailer := &proto.ImportTrailer{Meta: meta}
	if err := stream.Send(&proto.ImportResponse{Trailer: trailer}); err != nil {
		return err
	}

	return wg.Wait()
}

func (plugin *importerPluginServer) Open(req *proto.OpenRequest, stream grpc.ServerStreamingServer[proto.OpenResponse]) error {
	if req.Record == nil {
		return status.Error(codes.InvalidArgument, "missing record")
	}

	if _, err := plugin.instance.get(); err != nil {
		return err
	}

	rd := plugin.readers.Get(&integration.Record{
		Pathname:  req.Record.Pathname,
		IsXattr:   req.Record.IsXattr,
		XattrName: req.Record.XattrName,
		XattrType: integration.Attribute(req.Record.XattrType),
		Target:    req.Record.Target,
	})
	if rd == nil {
		return fs.ErrNotExist
	}
	defer rd.Close()

	var buf = make([]byte, 1024*1024)
	for {
		n, err := rd.Read(buf)
		if n > 0 {
			err := stream.Send(&proto.OpenResponse{
				Chunk: buf[:n],
			})
			if err != nil {
				return err
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}

func (plugin *importerPluginServer) Close(ctx context.Context, req *proto.CloseRequest) (*proto.CloseResponse, error) {
	imp, err := plugin.instance.take()
	if err != nil {
		return nil, err
	}

	plugin.readers.Close()

	// let an import the client gave up on finish its cleanup.  The
	// importer is closed even when ctx ends the wait first.
	_ = plugin.instance.wait(ctx)

	if err := imp.Close(ctx); err != nil {
		return nil, err
	}
	return &proto.CloseResponse{}, nil
}

// RunImporter starts the gRPC server for the importer plugin.
func RunImporter(constructor integration.ImporterFn) error {
	listener, closer, err := initListener()
	if err != nil {
		return fmt.Errorf("failed to initialize connection: %w", err)
	}
	defer closer.Close()

	return RunImporterOn(constructor, listener)
}

func RunImporterOn(constructor integration.ImporterFn, listener net.Listener) error {
	server := grpc.NewServer()
	proto.RegisterImporterServer(server, &importerPluginServer{
		constructor: constructor,
	})
	return server.Serve(listener)
}
