package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/PlakarKorp/integration-sdk"
	"github.com/PlakarKorp/integration-sdk/location"
	conn "github.com/PlakarKorp/integration-sdk/proto"
	proto "github.com/PlakarKorp/integration-sdk/proto/exporter"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// ---------------------------------------------------------------------------
// A fake exporter, standing in for the plugin's own implementation
// ---------------------------------------------------------------------------

type gotRecord struct {
	pathname string
	payload  []byte
	err      error
}

type fakeExporter struct {
	mu   sync.Mutex
	got  []gotRecord
	meta map[string]string

	// readLimit, when positive, makes the exporter close a payload
	// after that many bytes instead of reading it to the end.
	readLimit int

	// closeEarly makes the exporter close the payload itself before
	// acking the record, which closes it once more.
	closeEarly bool

	// readPastEnd makes the exporter read once more after the end of
	// the payload, which must be io.EOF again.
	readPastEnd bool

	// reading and seen, when set, report a record about to be read
	// and one that has been.
	reading chan struct{}
	seen    chan gotRecord
}

func (f *fakeExporter) Origin() string              { return "o" }
func (f *fakeExporter) Type() string                { return "t" }
func (f *fakeExporter) Root() string                { return "/" }
func (f *fakeExporter) Flags() location.Flags       { return 0 }
func (f *fakeExporter) Ping(context.Context) error  { return nil }
func (f *fakeExporter) Close(context.Context) error { return nil }

func (f *fakeExporter) Export(ctx context.Context, meta map[string]string, records <-chan *integration.Record, results chan<- *integration.Result) error {
	defer close(results)

	f.mu.Lock()
	f.meta = meta
	f.mu.Unlock()

	var wg sync.WaitGroup
	for record := range records {
		wg.Go(func() {
			results <- f.consume(record)
		})
	}
	wg.Wait()

	return nil
}

func (f *fakeExporter) consume(record *integration.Record) *integration.Result {
	got := gotRecord{pathname: record.Pathname}

	if f.reading != nil {
		f.reading <- struct{}{}
	}

	if record.Reader != nil {
		var rd io.Reader = record.Reader
		if f.readLimit > 0 {
			rd = io.LimitReader(rd, int64(f.readLimit))
		}
		got.payload, got.err = io.ReadAll(rd)
		if f.readPastEnd && got.err == nil {
			if n, err := rd.Read(make([]byte, 1)); n != 0 || err != io.EOF {
				got.err = fmt.Errorf("read past the end: got %d, %v", n, err)
			}
		}
		if f.closeEarly {
			record.Reader.Close()
		}
	}

	f.mu.Lock()
	f.got = append(f.got, got)
	f.mu.Unlock()

	if f.seen != nil {
		f.seen <- got
	}

	return record.Ok()
}

func (f *fakeExporter) records() []gotRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]gotRecord(nil), f.got...)
}

// failingExporter takes no record and gives up with whatever error it
// is sent on fail.
type failingExporter struct {
	fakeExporter
	fail chan error
}

func (f *failingExporter) Export(ctx context.Context, _ map[string]string, records <-chan *integration.Record, results chan<- *integration.Result) error {
	defer close(results)
	return <-f.fail
}

// ---------------------------------------------------------------------------
// scaffolding
// ---------------------------------------------------------------------------

// exportStream is an Export stream driven by the test: Recv returns
// once the test hands it a request, so that the test knows the plugin
// got it.
type exportStream struct {
	grpc.ServerStream
	ctx context.Context
	in  chan *proto.ExportRequest
}

func (s *exportStream) Context() context.Context { return s.ctx }

func (s *exportStream) Send(*proto.ExportResponse) error { return nil }

func (s *exportStream) Recv() (*proto.ExportRequest, error) {
	select {
	case req := <-s.in:
		return req, nil
	case <-s.ctx.Done():
		return nil, s.ctx.Err()
	}
}

// putDataStream is a PutData stream that sends reqs and keeps the
// response.
type putDataStream struct {
	grpc.ServerStream
	ctx  context.Context
	reqs []*proto.PutDataRequest
	res  *proto.PutDataResponse
}

func (s *putDataStream) Context() context.Context { return s.ctx }

func (s *putDataStream) Recv() (*proto.PutDataRequest, error) {
	if len(s.reqs) == 0 {
		return nil, io.EOF
	}
	req := s.reqs[0]
	s.reqs = s.reqs[1:]
	return req, nil
}

func (s *putDataStream) SendAndClose(res *proto.PutDataResponse) error {
	s.res = res
	return nil
}

func dialPlugin(t *testing.T, exp integration.Exporter) proto.ExporterClient {
	t.Helper()

	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	proto.RegisterExporterServer(srv, &exporterPluginServer{
		constructor: func(context.Context, *integration.Options, string, map[string]string) (integration.Exporter, error) {
			return exp, nil
		},
	})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)

	return dialOn(t, lis)
}

// dialOn connects to a plugin already listening on lis and inits it.
func dialOn(t *testing.T, lis *bufconn.Listener) proto.ExporterClient {
	t.Helper()

	client := proto.NewExporterClient(connect(t, lis))
	_, err := client.Init(t.Context(), &proto.InitRequest{
		Options: &proto.Options{Maxconcurrency: 4},
		Proto:   "p",
	})
	require.NoError(t, err)

	return client
}

// connect opens a client connection to whatever listens on lis.
func connect(t *testing.T, lis *bufconn.Listener) *grpc.ClientConn {
	t.Helper()

	conn, err := grpc.NewClient("passthrough://bufconn",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	return conn
}

func recordOf(pathname string, size int64) *conn.Record {
	return conn.RecordToProto(&integration.Record{
		Pathname: pathname,
		FileInfo: integration.FileInfo{Lname: pathname, Lsize: size, Lmode: 0o644},
		// RecordToProto only looks at whether this is set
		Reader: io.NopCloser(strings.NewReader("")),
	})
}

func entryOf(pathname string, size int64) *proto.ExportEntry {
	return &proto.ExportEntry{Record: recordOf(pathname, size)}
}

// putData uploads one payload the way the client does.
// It runs on helper goroutines too, so it reports with assert and returns
// nil on failure instead of stopping the test.
func putData(t *testing.T, client proto.ExporterClient, id uint64, body []byte, readErr error) *proto.PutDataResponse {
	t.Helper()

	stream, err := client.PutData(t.Context())
	if !assert.NoError(t, err, "PutData") {
		return nil
	}

	// the exporter may hang up at any point, which ends the stream
	// with io.EOF and is answered by the response, not by the send.
	send := func(req *proto.PutDataRequest) bool {
		err := stream.Send(req)
		if err != nil && !errors.Is(err, io.EOF) {
			assert.NoError(t, err, "send")
		}
		return err == nil
	}

	send(&proto.PutDataRequest{
		Packet: &proto.PutDataRequest_Id{Id: id},
	})

	if readErr != nil {
		send(&proto.PutDataRequest{
			Packet: &proto.PutDataRequest_Error{Error: readErr.Error()},
		})
	} else {
		for chunk := range chunked(body, 4096) {
			pkt := &proto.PutDataRequest_Chunk{Chunk: chunk}
			if !send(&proto.PutDataRequest{Packet: pkt}) {
				break
			}
		}
	}

	res, err := stream.CloseAndRecv()
	assert.NoError(t, err, "CloseAndRecv")

	return res
}

// chunked yields body one message at a time, the way a client sends it.
func chunked(body []byte, size int) iter.Seq[[]byte] {
	return func(yield func([]byte) bool) {
		for len(body) > size {
			if !yield(body[:size]) {
				return
			}
			body = body[size:]
		}
		yield(body)
	}
}

// exportEntries runs a whole Export session, sending entries and
// uploading the bodies the dispatch function hands back.
func exportEntries(t *testing.T, client proto.ExporterClient, entries []*proto.ExportEntry, upload func()) {
	t.Helper()

	stream, err := client.Export(t.Context())
	require.NoError(t, err)

	results := make(chan int, 1)
	go func() {
		n := 0
		for {
			if _, err := stream.Recv(); err != nil {
				results <- n
				return
			}
			n++
		}
	}()

	for _, entry := range entries {
		err := stream.Send(&proto.ExportRequest{
			Packet: &proto.ExportRequest_Entry{Entry: entry},
		})
		require.NoError(t, err, "send entry")
	}

	if upload != nil {
		upload()
	}

	require.NoError(t, stream.CloseSend())

	select {
	case <-results:
	case <-time.After(5 * time.Second):
		require.Fail(t, "timeout waiting for the export to finish")
	}
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func TestExporterServerInlinePayload(t *testing.T) {
	for _, tc := range []struct {
		name string
		body []byte
	}{
		{"empty", []byte{}},
		{"small", []byte("data")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exp := &fakeExporter{}
			client := dialPlugin(t, exp)

			entry := entryOf("/f", int64(len(tc.body)))
			entry.Chunk = tc.body

			exportEntries(t, client, []*proto.ExportEntry{entry}, nil)

			got := exp.records()
			require.Len(t, got, 1)
			require.Equal(t, tc.body, got[0].payload)
		})
	}
}

// The record and its body travel on different streams, and gRPC does
// not order them: both arrival orders have to work.
func TestExporterServerStreamedPayload(t *testing.T) {
	body := bytes.Repeat([]byte("x"), 128*1024)

	for _, tc := range []struct {
		name        string
		uploadFirst bool
	}{
		{"entry first", false},
		{"payload first", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exp := &fakeExporter{}
			client := dialPlugin(t, exp)

			entry := entryOf("/f", int64(len(body)))
			entry.Id = 1

			upload := func() { putData(t, client, 1, body, nil) }
			if tc.uploadFirst {
				done := make(chan struct{})
				go func() {
					defer close(done)
					putData(t, client, 1, body, nil)
				}()
				// the upload blocks until the record shows up
				exportEntries(t, client, []*proto.ExportEntry{entry}, nil)
				<-done
			} else {
				exportEntries(t, client, []*proto.ExportEntry{entry}, upload)
			}

			got := exp.records()
			require.Len(t, got, 1)
			require.NoError(t, got[0].err)
			require.True(t, bytes.Equal(body, got[0].payload), "payload: got %d bytes, want %d", len(got[0].payload), len(body))
		})
	}
}

// A payload the client could not read reaches the exporter as a read
// error on that record, and that record only.  Anything the client sends
// after the error is ignored, and it is not told the exporter gave up.
func TestExporterServerPayloadError(t *testing.T) {
	suite := []struct {
		name    string
		after   []*proto.PutDataRequest
		payload string
	}{
		{"error only", nil, ""},
		{"data after the error", []*proto.PutDataRequest{
			{Packet: &proto.PutDataRequest_Chunk{Chunk: []byte("y")}},
		}, "x"},
	}

	for _, tc := range suite {
		t.Run(tc.name, func(t *testing.T) {
			exp := &fakeExporter{}
			client := dialPlugin(t, exp)

			entry := entryOf("/f", 4096)
			entry.Id = 1

			reqs := []*proto.PutDataRequest{
				{Packet: &proto.PutDataRequest_Id{Id: 1}},
			}
			if tc.payload != "" {
				reqs = append(reqs, &proto.PutDataRequest{
					Packet: &proto.PutDataRequest_Chunk{Chunk: []byte(tc.payload)},
				})
			}
			reqs = append(reqs, &proto.PutDataRequest{
				Packet: &proto.PutDataRequest_Error{Error: "boom"},
			})
			reqs = append(reqs, tc.after...)

			var res *proto.PutDataResponse
			exportEntries(t, client, []*proto.ExportEntry{entry}, func() {
				stream, err := client.PutData(t.Context())
				require.NoError(t, err)
				for _, req := range reqs {
					// the plugin may have answered already
					if err := stream.Send(req); !errors.Is(err, io.EOF) {
						require.NoError(t, err, "send")
					}
				}
				res, err = stream.CloseAndRecv()
				require.NoError(t, err)
			})

			require.False(t, res.Aborted, "PutData response says aborted, want the client's error to stand")

			got := exp.records()
			require.Len(t, got, 1)
			require.ErrorContains(t, got[0].err, "boom")
			require.Equal(t, tc.payload, string(got[0].payload))
		})
	}
}

// An exporter that stops reading a record early says so through the
// response, so that the client can tell it from a broken stream.
func TestExporterServerAbortedPayload(t *testing.T) {
	exp := &fakeExporter{readLimit: 16}
	client := dialPlugin(t, exp)

	entry := entryOf("/f", 1<<20)
	entry.Id = 1

	var res *proto.PutDataResponse
	exportEntries(t, client, []*proto.ExportEntry{entry}, func() {
		res = putData(t, client, 1, bytes.Repeat([]byte("x"), 1<<20), nil)
	})

	require.NotNil(t, res)
	require.True(t, res.Aborted, "PutData response %v, want aborted", res)
}

// A PutData that sends a bad packet must fail the payload, not leave
// the exporter waiting on it.
func TestExporterServerBadPutData(t *testing.T) {
	suite := []struct {
		name string
		bad  *proto.PutDataRequest
	}{
		{"id sent twice", &proto.PutDataRequest{
			Packet: &proto.PutDataRequest_Id{Id: 2},
		}},
		{"unknown packet", &proto.PutDataRequest{}},
	}

	for _, tc := range suite {
		t.Run(tc.name, func(t *testing.T) {
			exp := &fakeExporter{}
			client := dialPlugin(t, exp)

			entry := entryOf("/f", 1<<20)
			entry.Id = 1

			exportEntries(t, client, []*proto.ExportEntry{entry}, func() {
				stream, err := client.PutData(t.Context())
				require.NoError(t, err)
				for _, req := range []*proto.PutDataRequest{
					{Packet: &proto.PutDataRequest_Id{Id: 1}},
					{Packet: &proto.PutDataRequest_Chunk{Chunk: []byte("x")}},
					tc.bad,
				} {
					require.NoError(t, stream.Send(req), "send")
				}
				_, err = stream.CloseAndRecv()
				require.Error(t, err, "PutData accepted a bad packet")
			})

			got := exp.records()
			require.Len(t, got, 1)
			require.Error(t, got[0].err, "read %d bytes and no error, want the payload failed", len(got[0].payload))
		})
	}
}

// The whole point: the receive goroutine no longer waits for one
// payload before taking the next record.
func TestExporterServerRecordsDoNotWaitOnPayloads(t *testing.T) {
	const count = 4

	exp := &fakeExporter{}
	client := dialPlugin(t, exp)

	body := bytes.Repeat([]byte("x"), 64*1024)

	entries := make([]*proto.ExportEntry, count)
	for i := range entries {
		entries[i] = entryOf("/f", int64(len(body)))
		entries[i].Id = uint64(i + 1)
	}

	// Every entry is sent before any payload is uploaded, which the
	// legacy protocol could not do: it would deadlock on the first.
	exportEntries(t, client, entries, func() {
		var wg sync.WaitGroup
		for i := range entries {
			wg.Add(1)
			go func() {
				defer wg.Done()
				putData(t, client, uint64(i+1), body, nil)
			}()
		}
		wg.Wait()
	})

	got := exp.records()
	require.Len(t, got, count)
	for i, rec := range got {
		require.NoError(t, rec.err, "record %d", i)
		require.True(t, bytes.Equal(body, rec.payload), "record %d: payload is %d bytes, want %d", i, len(rec.payload), len(body))
	}
}

// The old protocol, where the payload follows the record on the Export
// stream itself, has to keep working untouched.
func TestExporterServerLegacyProtocol(t *testing.T) {
	for _, tc := range []struct {
		name string
		exp  *fakeExporter
	}{
		{"read to the end", &fakeExporter{}},
		{"closed before the ack", &fakeExporter{closeEarly: true}},
		{"read past the end", &fakeExporter{readPastEnd: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			legacyExport(t, tc.exp)
		})
	}
}

// legacyExport runs an Export session with the old protocol and checks
// the exporter got every record and payload.
func legacyExport(t *testing.T, exp *fakeExporter) {
	t.Helper()

	body := bytes.Repeat([]byte("x"), 32*1024)

	client := dialPlugin(t, exp)

	stream, err := client.Export(t.Context())
	require.NoError(t, err)

	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if _, err := stream.Recv(); err != nil {
				return
			}
		}
	}()

	send := func(packet *proto.ExportRequest) {
		t.Helper()
		require.NoError(t, stream.Send(packet))
	}

	for _, pathname := range []string{"/a", "/b"} {
		send(&proto.ExportRequest{
			Packet: &proto.ExportRequest_Record{
				Record: recordOf(pathname, int64(len(body))),
			},
		})
		for chunk := range chunked(body, 4096) {
			pkt := &proto.ExportRequest_Chunk{Chunk: chunk}
			send(&proto.ExportRequest{Packet: pkt})
		}
		// the terminator telling the reader it reached the end
		send(&proto.ExportRequest{
			Packet: &proto.ExportRequest_Chunk{Chunk: nil},
		})
	}

	require.NoError(t, stream.CloseSend())

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		require.Fail(t, "timeout waiting for the export to finish")
	}

	got := exp.records()
	require.Len(t, got, 2)
	for i, rec := range got {
		require.NoError(t, rec.err, "record %d", i)
		require.True(t, bytes.Equal(body, rec.payload), "record %d: payload is %d bytes, want %d", i, len(rec.payload), len(body))
	}
}

// When the exporter fails, the records it never got are released, so
// that their uploads end instead of writing to payloads nobody reads.
// This drives the plugin directly: over gRPC there is no telling
// whether an entry got to the plugin before the exporter gave up.
func TestExporterServerExportFailure(t *testing.T) {
	suite := []struct {
		name        string
		concurrency int64
		entries     uint64
	}{
		{"queued", 4, 1},
		{"waiting to be queued", 1, 2},
	}

	for _, tc := range suite {
		t.Run(tc.name, func(t *testing.T) {
			exp := &failingExporter{fail: make(chan error)}
			plugin := &exporterPluginServer{
				constructor: func(context.Context, *integration.Options, string, map[string]string) (integration.Exporter, error) {
					return exp, nil
				},
			}
			_, err := plugin.Init(t.Context(), &proto.InitRequest{
				Options: &proto.Options{Maxconcurrency: tc.concurrency},
			})
			require.NoError(t, err)

			// what gRPC does when the handler returns
			ctx, cancel := context.WithCancel(t.Context())
			stream := &exportStream{ctx: ctx, in: make(chan *proto.ExportRequest)}
			exported := make(chan error, 1)
			go func() {
				exported <- plugin.Export(stream)
				cancel()
			}()

			uploads := make(chan *putDataStream, tc.entries)
			for id := uint64(1); id <= tc.entries; id++ {
				entry := entryOf(fmt.Sprintf("/f%d", id), 1<<20)
				entry.Id = id
				stream.in <- &proto.ExportRequest{
					Packet: &proto.ExportRequest_Entry{Entry: entry},
				}

				pd := &putDataStream{ctx: t.Context()}
				pd.reqs = append(pd.reqs, &proto.PutDataRequest{
					Packet: &proto.PutDataRequest_Id{Id: id},
				})
				for chunk := range chunked(bytes.Repeat([]byte("x"), 1<<20), 4096) {
					pd.reqs = append(pd.reqs, &proto.PutDataRequest{
						Packet: &proto.PutDataRequest_Chunk{Chunk: chunk},
					})
				}
				go func() {
					assert.NoError(t, plugin.PutData(pd))
					uploads <- pd
				}()
			}

			exp.fail <- errors.New("boom")
			require.ErrorContains(t, <-exported, "boom")

			for range tc.entries {
				select {
				case pd := <-uploads:
					require.NotNil(t, pd.res)
					require.True(t, pd.res.Aborted, "PutData response %v, want aborted", pd.res)
				case <-time.After(5 * time.Second):
					require.Fail(t, "an upload is still blocked on a payload nobody will read")
				}
			}
		})
	}
}

// the exporter should terminate on Close even if it is holding a
// payload that was never picked up.
func TestExporterServerReleasesPayloadsOnClose(t *testing.T) {
	exp := &fakeExporter{
		reading: make(chan struct{}, 1),
		seen:    make(chan gotRecord, 1),
	}
	client := dialPlugin(t, exp)

	stream, err := client.Export(t.Context())
	require.NoError(t, err)

	entry := entryOf("/f", 1<<20)
	entry.Id = 1
	err = stream.Send(&proto.ExportRequest{
		Packet: &proto.ExportRequest_Entry{Entry: entry},
	})
	require.NoError(t, err, "send entry")

	// Wait until the exporter holds the record, so that we know it
	// is about to block on a payload we are never going to upload.
	select {
	case <-exp.reading:
	case <-time.After(5 * time.Second):
		require.Fail(t, "timeout waiting for the exporter to get the record")
	}

	_, err = client.Close(t.Context(), &proto.CloseRequest{})
	require.NoError(t, err)

	select {
	case got := <-exp.seen:
		require.Error(t, got.err, "the payload read succeeded, want the session error")
	case <-time.After(5 * time.Second):
		require.Fail(t, "the exporter is still blocked on a payload nobody will send")
	}
}

// the handshake is what puts a client on the entry protocol.
func TestExporterServerAnnouncesPutData(t *testing.T) {
	plugin := &exporterPluginServer{
		constructor: func(context.Context, *integration.Options, string, map[string]string) (integration.Exporter, error) {
			return &fakeExporter{}, nil
		},
	}

	res, err := plugin.Init(t.Context(), &proto.InitRequest{
		Options: &proto.Options{Maxconcurrency: 4},
		Proto:   "p",
	})
	require.NoError(t, err)
	require.True(t, res.HasPutData, "the handshake does not announce PutData support")
	require.True(t, res.HasExportHeader, "the handshake does not announce the export header")
}

// the metadata is optional, and only ever the first message.
func TestExporterServerExportMeta(t *testing.T) {
	meta := map[string]string{"snapshot": "abcd"}
	header := &proto.ExportRequest{
		Packet: &proto.ExportRequest_Header{
			Header: &proto.ExportHeader{Meta: meta},
		},
	}
	entry := func(pathname string) *proto.ExportRequest {
		e := entryOf(pathname, 4)
		e.Chunk = []byte("data")
		return &proto.ExportRequest{
			Packet: &proto.ExportRequest_Entry{Entry: e},
		}
	}

	for _, tc := range []struct {
		name     string
		packets  []*proto.ExportRequest
		wantMeta map[string]string
		wantGot  int
		wantErr  bool
	}{
		{"header", []*proto.ExportRequest{header, entry("/a"), entry("/b")}, meta, 2, false},
		{"header only", []*proto.ExportRequest{header}, meta, 0, false},
		{"no header", []*proto.ExportRequest{entry("/a"), entry("/b")}, nil, 2, false},
		{"empty", nil, nil, 0, false},
		{"header after a record", []*proto.ExportRequest{entry("/a"), header}, nil, 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exp := &fakeExporter{}
			client := dialPlugin(t, exp)

			stream, err := client.Export(t.Context())
			require.NoError(t, err)

			for _, pkt := range tc.packets {
				require.NoError(t, stream.Send(pkt))
			}
			require.NoError(t, stream.CloseSend())

			done := make(chan error, 1)
			go func() {
				for {
					if _, err := stream.Recv(); err != nil {
						done <- err
						return
					}
				}
			}()

			select {
			case err := <-done:
				if tc.wantErr {
					require.NotErrorIs(t, err, io.EOF)
				} else {
					require.ErrorIs(t, err, io.EOF)
				}
			case <-time.After(5 * time.Second):
				require.Fail(t, "timeout waiting for the export to finish")
			}

			exp.mu.Lock()
			defer exp.mu.Unlock()
			require.Equal(t, tc.wantMeta, exp.meta)
			require.Len(t, exp.got, tc.wantGot)
		})
	}
}

// cleaningExporter cleans up for as long as the test says once its
// stream is cancelled.
type cleaningExporter struct {
	*slowCleanup
}

func (e *cleaningExporter) Origin() string             { return "o" }
func (e *cleaningExporter) Type() string               { return "t" }
func (e *cleaningExporter) Root() string               { return "/" }
func (e *cleaningExporter) Flags() location.Flags      { return 0 }
func (e *cleaningExporter) Ping(context.Context) error { return nil }

func (e *cleaningExporter) Export(ctx context.Context, _ map[string]string, _ <-chan *integration.Record, results chan<- *integration.Result) error {
	defer close(results)
	return e.run(ctx)
}

func (e *cleaningExporter) Close(context.Context) error {
	e.close()
	return nil
}

// startCancelledExport starts an export on exp and cancels it once the
// exporter runs, as a client giving up does.
func startCancelledExport(t *testing.T, exp *cleaningExporter) proto.ExporterClient {
	t.Helper()
	client := dialPlugin(t, exp)

	ctx, cancel := context.WithCancel(t.Context())
	stream, err := client.Export(ctx)
	require.NoError(t, err)
	err = stream.Send(&proto.ExportRequest{
		Packet: &proto.ExportRequest_Header{Header: &proto.ExportHeader{}},
	})
	require.NoError(t, err)

	waitFor(t, exp.running, "the export to start")
	cancel()
	waitFor(t, exp.started, "the export to start cleaning up")
	return client
}

func TestExporterServerCloseWaitsForCancelledExport(t *testing.T) {
	exp := &cleaningExporter{newSlowCleanup()}
	client := startCancelledExport(t, exp)

	closed := make(chan error, 1)
	go func() {
		_, err := client.Close(t.Context(), &proto.CloseRequest{})
		closed <- err
	}()

	select {
	case <-closed:
		require.Fail(t, "Close returned while the cancelled export was still cleaning up")
	case <-time.After(100 * time.Millisecond):
	}

	close(exp.finish)
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		require.Fail(t, "Close did not return after the export cleaned up")
	}
	require.True(t, <-exp.closed, "the exporter was closed before its export cleaned up")
}

func TestExporterServerCloseStopsWaitingWithContext(t *testing.T) {
	exp := &cleaningExporter{newSlowCleanup()}
	defer close(exp.finish)
	client := startCancelledExport(t, exp)

	// the client's call ends with the same deadline the server waits by.
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	_, err := client.Close(ctx, &proto.CloseRequest{})
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	select {
	case clean := <-exp.closed:
		require.False(t, clean)
	case <-time.After(5 * time.Second):
		require.Fail(t, "the exporter was not closed after the wait ran out")
	}
}
