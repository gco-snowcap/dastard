package dastard

import (
	"bytes"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
)

// readBatch decodes one Arrow IPC stream holding one record batch.
func readBatch(t *testing.T, stream []byte) arrow.RecordBatch {
	t.Helper()
	r, err := ipc.NewReader(bytes.NewReader(stream))
	if err != nil {
		t.Fatalf("message is not an Arrow IPC stream: %v", err)
	}
	defer r.Release()
	if !r.Next() {
		t.Fatalf("Arrow IPC stream holds no record batch")
	}
	batch := r.RecordBatch()
	batch.Retain()
	if r.Next() {
		t.Errorf("Arrow IPC stream holds more than one record batch")
	}
	return batch
}

// messages makes the messages startSocket would send for `records`.
func messages(t *testing.T, records []*DataRecord, toBatches func([]*DataRecord) []arrow.RecordBatch) [][]byte {
	t.Helper()
	var streams [][]byte
	for _, batch := range toBatches(records) {
		stream, err := ipcStream(new(bytes.Buffer), batch)
		batch.Release()
		if err != nil {
			t.Fatal(err)
		}
		streams = append(streams, stream)
	}
	return streams
}

// TestRecordsMessages checks that one block's records of every channel go into one message per sample type, with
// every field.
func TestRecordsMessages(t *testing.T) {
	t0 := time.Unix(1722087044, 504154880)
	unsigned := []RawType{1, 2, 3, 400, 5}
	signed := []RawType{65535, 2, 65534} // -1, 2, -2
	records := []*DataRecord{
		{channelIndex: 3, data: unsigned, trigTime: t0, trigFrame: 100, presamples: 2, sampPeriod: 1e-6, voltsPerArb: 0.5},
		{channelIndex: 7, data: signed, trigTime: t0, trigFrame: 101, presamples: 1, signed: true},
		{channelIndex: 4, data: unsigned, trigTime: t0.Add(time.Millisecond), trigFrame: 1100, presamples: 2},
	}
	streams := messages(t, records, recordsBatches)
	if len(streams) != 2 {
		t.Fatalf("%d messages, want one per sample type (2)", len(streams))
	}

	batch := readBatch(t, streams[0])
	defer batch.Release()
	if batch.NumRows() != 2 {
		t.Fatalf("unsigned message has %d records, want 2", batch.NumRows())
	}
	if got := batch.Column(0).(*array.Uint16).Uint16Values(); got[0] != 3 || got[1] != 4 {
		t.Errorf("channel_index %v, want [3 4]", got)
	}
	if got := batch.Column(1).(*array.Timestamp).Value(1); int64(got) != t0.Add(time.Millisecond).UnixNano() {
		t.Errorf("trig_time %d, want %d", got, t0.Add(time.Millisecond).UnixNano())
	}
	if got := batch.Column(2).(*array.Int64).Value(1); got != 1100 {
		t.Errorf("trig_frame %d, want 1100", got)
	}
	if got := batch.Column(3).(*array.Uint32).Value(0); got != 2 {
		t.Errorf("presamples %d, want 2", got)
	}
	if got := batch.Column(4).(*array.Float32).Value(0); got != 1e-6 {
		t.Errorf("sample_period %g, want 1e-6", got)
	}
	if got := batch.Column(5).(*array.Float32).Value(0); got != 0.5 {
		t.Errorf("volts_per_arb %g, want 0.5", got)
	}
	pulses := batch.Column(6).(*array.List)
	start, end := pulses.ValueOffsets(0)
	samples := pulses.ListValues().(*array.Uint16).Uint16Values()[start:end]
	if len(samples) != len(unsigned) || samples[3] != 400 {
		t.Errorf("pulse %v, want %v", samples, unsigned)
	}

	batch = readBatch(t, streams[1])
	defer batch.Release()
	if ch := batch.Column(0).(*array.Uint16).Value(0); ch != 7 || batch.NumRows() != 1 {
		t.Fatalf("signed message: channel %d with %d records, want channel 7 with 1", ch, batch.NumRows())
	}
	got := batch.Column(6).(*array.List).ListValues().(*array.Int16).Int16Values()
	if len(got) != 3 || got[0] != -1 || got[1] != 2 || got[2] != -2 {
		t.Errorf("signed pulse %v, want [-1 2 -2]", got)
	}
}

// TestSummariesMessages checks the summaries message of one record.
func TestSummariesMessages(t *testing.T) {
	rec := &DataRecord{channelIndex: 5, data: make([]RawType, 9), trigTime: time.Unix(10, 0), trigFrame: 42, presamples: 3,
		pretrigMean: 1000.5, peakValue: 200, pulseRMS: 50, pulseAverage: 40, residualStdDev: 1.5, modelCoefs: []float64{1, 2, 3}}
	batch := readBatch(t, messages(t, []*DataRecord{rec}, summariesBatches)[0])
	defer batch.Release()
	if ch := batch.Column(0).(*array.Uint16).Value(0); ch != 5 || batch.NumRows() != 1 {
		t.Fatalf("channel %d with %d records, want channel 5 with 1", ch, batch.NumRows())
	}
	if got := batch.Column(4).(*array.Uint32).Value(0); got != 9 {
		t.Errorf("samples %d, want 9", got)
	}
	if got := batch.Column(5).(*array.Float32).Value(0); got != 1000.5 {
		t.Errorf("pretrig_mean %g, want 1000.5", got)
	}
	if got := batch.Column(9).(*array.Float32).Value(0); got != 1.5 {
		t.Errorf("residual_std_dev %g, want 1.5", got)
	}
	if got := batch.Column(10).(*array.List).ListValues().(*array.Float64).Float64Values(); len(got) != 3 || got[2] != 3 {
		t.Errorf("model_coefs %v, want [1 2 3]", got)
	}
}
