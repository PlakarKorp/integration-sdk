package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"

	"github.com/PlakarKorp/integration-sdk"
	"github.com/PlakarKorp/integration-sdk/location"
	conn "github.com/PlakarKorp/integration-sdk/proto"
	proto "github.com/PlakarKorp/integration-sdk/proto/exporter"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type exporterPluginServer struct {
	constructor    integration.ExporterFn
	instance       instance[integration.Exporter]
	maxConcurrency int
	flags          location.Flags

	// inflight matches the records on the Export stream with the
	// PutData streams carrying their payloads.
	inflight payloads

	proto.UnimplementedExporterServer
}

var (
	ErrExporterClosed = errors.New("the exporter is closed")
)

func (plugin *exporterPluginServer) Init(ctx context.Context, req *proto.InitRequest) (*proto.InitResponse, error) {
	if req.Options == nil {
		return nil, status.Error(codes.InvalidArgument, "missing options")
	}

	opts := integration.Options{
		MaxConcurrency:  max(1, int(req.Options.Maxconcurrency)),
		Hostname:        req.Options.Hostname,
		OperatingSystem: req.Options.Os,
		Architecture:    req.Options.Arch,
		CWD:             req.Options.Cwd,
		Excludes:        req.Options.Excludes,
		NoXattr:         req.Options.Noxattr,
	}

	exp, err := plugin.instance.init(func() (integration.Exporter, error) {
		exp, err := plugin.constructor(ctx, &opts, req.Proto, req.Config)
		if err != nil {
			return nil, err
		}
		plugin.flags = exp.Flags()
		plugin.maxConcurrency = opts.MaxConcurrency
		return exp, nil
	})
	if err != nil {
		return nil, err
	}

	return &proto.InitResponse{
		Origin:          exp.Origin(),
		Type:            exp.Type(),
		Root:            exp.Root(),
		Flags:           uint32(plugin.flags),
		HasPutData:      true,
		HasExportHeader: true,
	}, nil
}

func (plugin *exporterPluginServer) Ping(ctx context.Context, req *proto.PingRequest) (*proto.PingResponse, error) {
	exp, err := plugin.instance.get()
	if err != nil {
		return nil, err
	}

	if err := exp.Ping(ctx); err != nil {
		return nil, err
	}

	return &proto.PingResponse{}, nil
}

type streamReader struct {
	end    chan struct{}
	eof    bool
	stream grpc.BidiStreamingServer[proto.ExportRequest, proto.ExportResponse]
	buf    bytes.Buffer

	// Record.Ok() and Record.Error() close the reader too, so the
	// exporter may well have closed it already.
	closeOnce sync.Once
	closeErr  error
}

func open(stream grpc.BidiStreamingServer[proto.ExportRequest, proto.ExportResponse], end chan struct{}) io.ReadCloser {
	return &streamReader{
		stream: stream,
		end:    end,
	}
}

func (s *streamReader) Read(p []byte) (n int, err error) {
	if s.buf.Len() != 0 {
		n, err = s.buf.Read(p)
		if n > 0 || err != nil {
			return n, err
		}
	}

	// don't attempt to read more on the stream, we got to
	// the end, or we'd consume the next record.
	if s.eof {
		return 0, io.EOF
	}

	fileResponse, err := s.stream.Recv()
	if err != nil {
		if err == io.EOF {
			return 0, io.ErrUnexpectedEOF
		}
		return 0, fmt.Errorf("failed to receive file data: %w", err)
	}

	if chunk := fileResponse.GetChunk(); chunk != nil {
		if len(chunk) == 0 {
			s.eof = true
		}

		s.buf.Write(chunk)
		n, err = s.buf.Read(p)
		if n > 0 || err != nil {
			return n, err
		}
	}
	return 0, fmt.Errorf("unexpected response: %v", fileResponse)
}

func (s *streamReader) Close() error {
	s.closeOnce.Do(func() {
		s.closeErr = s.close()
	})
	return s.closeErr
}

// We still drain this in order to avoid a misuse of the API (where someone
// would request less than what the server is sending), which leads to hangs.
func (s *streamReader) close() error {
	defer close(s.end)

	for !s.eof {
		res, err := s.stream.Recv()
		if errors.Is(err, io.EOF) {
			return io.ErrUnexpectedEOF
		} else if err != nil {
			return err
		}

		if chunk := res.GetChunk(); chunk != nil {
			if len(chunk) == 0 {
				break
			}
		} else {
			return fmt.Errorf("unexpected response: %v", res)
		}
	}
	return nil
}

// receiveRecords hands the records on the stream to the exporter,
// starting with first if it is not nil.
func (plugin *exporterPluginServer) receiveRecords(ctx context.Context, stream grpc.BidiStreamingServer[proto.ExportRequest, proto.ExportResponse], first *proto.ExportRequest, records chan *integration.Record) error {
	defer func() {
		close(records)

		// export failed so drain the records to avoid leaks.
		if ctx.Err() != nil {
			for record := range records {
				record.Close()
			}
		}
	}()

	for {
		res := first
		first = nil
		if res == nil {
			var err error
			res, err = stream.Recv()
			if err != nil {
				if errors.Is(err, io.EOF) {
					err = nil
				}
				return err
			}
		}

		var (
			err    error
			record *integration.Record
			end    chan struct{}
		)

		switch p := res.Packet.(type) {
		case *proto.ExportRequest_Record:
			record, end, err = plugin.receiveRecord(stream, p.Record)
		case *proto.ExportRequest_Entry:
			record, err = plugin.receiveEntry(p.Entry)
		default:
			err = fmt.Errorf("bad type; expected a record, got %T", res.Packet)
		}
		if err != nil {
			return err
		}

		select {
		case records <- record:
		case <-ctx.Done():
			// never handed out, so nobody else is going to
			// close it.
			record.Close()
			return ctx.Err()
		}

		// the legacy protocol carries the payload on this very
		// stream, so we cannot read the next record before the
		// exporter is done with this one.
		if end != nil {
			select {
			case <-end:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
}

// receiveRecord handles the legacy protocol, where the payload follows
// the record on the Export stream.
func (plugin *exporterPluginServer) receiveRecord(stream grpc.BidiStreamingServer[proto.ExportRequest, proto.ExportResponse], r *conn.Record) (*integration.Record, chan struct{}, error) {
	record, err := conn.RecordFromProto(r)
	if err != nil {
		return nil, nil, err
	}

	if !r.HasReader {
		return record, nil, nil
	}

	end := make(chan struct{})
	record.Reader = open(stream, end)

	return record, end, nil
}

// receiveEntry handles the entry protocol, where the payload is either
// inline or on a PutData stream of its own.
func (plugin *exporterPluginServer) receiveEntry(entry *proto.ExportEntry) (*integration.Record, error) {
	if entry.Record == nil {
		return nil, fmt.Errorf("entry without a record")
	}

	record, err := conn.RecordFromProto(entry.Record)
	if err != nil {
		return nil, err
	}

	switch {
	case entry.Chunk != nil && entry.Id != 0:
		return nil, fmt.Errorf("%s: payload both inline and on a stream", record.Pathname)
	case entry.Chunk != nil:
		record.Reader = io.NopCloser(bytes.NewReader(entry.Chunk))
	case entry.Id != 0:
		rd, err := plugin.inflight.reader(entry.Id)
		if err != nil {
			return nil, err
		}
		record.Reader = rd
	case entry.Record.HasReader:
		return nil, fmt.Errorf("%s: payload announced but not sent", record.Pathname)
	}

	return record, nil
}

// PutData receives the payload of one record, which the Export stream
// named with the same id.  Either stream can get here first.
func (plugin *exporterPluginServer) PutData(stream grpc.ClientStreamingServer[proto.PutDataRequest, proto.PutDataResponse]) (err error) {
	if _, err := plugin.instance.get(); err != nil {
		return err
	}

	req, err := stream.Recv()
	if errors.Is(err, io.EOF) {
		return fmt.Errorf("payload without an id")
	}
	if err != nil {
		return err
	}

	id, ok := req.Packet.(*proto.PutDataRequest_Id)
	if !ok {
		return fmt.Errorf("bad type; expected an ID, got %T",
			req.Packet)
	}

	wr, err := plugin.inflight.writer(id.Id)
	if err != nil {
		return err
	}
	defer func() { wr.CloseWithError(err) }()

	// consume the record's body
loop:
	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}

		switch p := req.Packet.(type) {
		case *proto.PutDataRequest_Chunk:
			if _, err := wr.Write(p.Chunk); err != nil {
				// the exporter closed the record early;
				// say so rather than let the client take
				// it for a broken stream.
				if errors.Is(err, io.ErrClosedPipe) {
					return stream.SendAndClose(&proto.PutDataResponse{Aborted: true})
				}
				return err
			}

		case *proto.PutDataRequest_Error:
			// the client could not read this record; the
			// exporter decides what that means for it.
			wr.CloseWithError(errors.New(p.Error))
			break loop

		default:
			return fmt.Errorf("bad type; expected data or error, got %T", req.Packet)
		}
	}

	wr.Close()

	return stream.SendAndClose(&proto.PutDataResponse{})
}

func (plugin *exporterPluginServer) transmitResults(stream grpc.BidiStreamingServer[proto.ExportRequest, proto.ExportResponse], results <-chan *integration.Result) error {
	for result := range results {
		hdr := proto.ExportResponse{
			Result: conn.ResultToProto(result),
		}
		if err := stream.Send(&hdr); err != nil {
			return err
		}
	}

	return nil
}

func (plugin *exporterPluginServer) Export(stream grpc.BidiStreamingServer[proto.ExportRequest, proto.ExportResponse]) error {
	exp, release, err := plugin.instance.acquire(stream.Context())
	if err != nil {
		return err
	}
	defer release()

	// the header is optional: older clients start with the records.
	first, err := stream.Recv()
	if err != nil && !errors.Is(err, io.EOF) {
		return err
	}

	var meta map[string]string
	if h, ok := first.GetPacket().(*proto.ExportRequest_Header); ok {
		meta = h.Header.GetMeta()
		first = nil
	}

	var (
		size    = plugin.maxConcurrency
		records = make(chan *integration.Record, size)
		results = make(chan *integration.Result, size)
		wg      = errgroup.Group{}
	)

	ctx, cancel := context.WithCancel(stream.Context())

	wg.Go(func() error {
		return plugin.receiveRecords(ctx, stream, first, records)
	})

	wg.Go(func() error {
		defer cancel()
		return plugin.transmitResults(stream, results)
	})

	if err := exp.Export(ctx, meta, records, results); err != nil {
		cancel()
		return err
	}

	return wg.Wait()
}

func (plugin *exporterPluginServer) Close(ctx context.Context, req *proto.CloseRequest) (*proto.CloseResponse, error) {
	exp, err := plugin.instance.take()
	if err != nil {
		return nil, err
	}

	// we are done for good: release the payloads still waiting,
	// before the exporter gets a chance to wait on one of them.
	plugin.inflight.fail(ErrExporterClosed)

	// let an export the client gave up on finish its cleanup.  The
	// exporter is closed even when ctx ends the wait first.
	_ = plugin.instance.wait(ctx)

	if err := exp.Close(ctx); err != nil {
		return nil, err
	}

	return &proto.CloseResponse{}, nil
}

// RunExporter launches the gRPC server for an exporter plugin.
//
// The given constructor will be used to initialize the exporter instance.
func RunExporter(constructor integration.ExporterFn) error {
	listener, closer, err := initListener()
	if err != nil {
		return fmt.Errorf("failed to initialize connection: %w", err)
	}
	defer closer.Close()

	return RunExporterOn(constructor, listener)
}

func RunExporterOn(constructor integration.ExporterFn, listener net.Listener) error {
	server := grpc.NewServer()
	proto.RegisterExporterServer(server, &exporterPluginServer{
		constructor: constructor,
	})
	return server.Serve(listener)
}
