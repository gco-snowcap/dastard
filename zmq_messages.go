package dastard

import (
	"bytes"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory/mallocator"
)

// Messages on the ZMQ records (Ports.Trigs) and summaries (Ports.Summaries) ports carry Arrow record batches.
// Each message is one frame: a complete Arrow IPC stream (schema, one record batch, end-of-stream marker) of the
// records of every channel from one data block, so any Arrow library reads it and a subscriber needs no earlier
// message. A records block whose channels differ in sample type (Lancero error channels are signed, its feedback
// channels unsigned) is published as two messages, unsigned samples first. The columns are described in
// doc/BINARY_FORMATS.md.

// arrowMemory holds the Arrow buffers of the messages being built in C memory, outside the Go heap, so building
// hundreds of messages a second adds no work for the garbage collector. Every batch and builder is released.
var arrowMemory = mallocator.NewMallocator()

var trigTimeType = &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"}

// recordsSchema gives the columns of a records message; the pulse samples are int16 when the data are signed.
func recordsSchema(signed bool) *arrow.Schema {
	var sample arrow.DataType = arrow.PrimitiveTypes.Uint16
	if signed {
		sample = arrow.PrimitiveTypes.Int16
	}
	return arrow.NewSchema([]arrow.Field{
		{Name: "channel_index", Type: arrow.PrimitiveTypes.Uint16},
		{Name: "trig_time", Type: trigTimeType},
		{Name: "trig_frame", Type: arrow.PrimitiveTypes.Int64},
		{Name: "presamples", Type: arrow.PrimitiveTypes.Uint32},
		{Name: "sample_period", Type: arrow.PrimitiveTypes.Float32},
		{Name: "volts_per_arb", Type: arrow.PrimitiveTypes.Float32},
		{Name: "pulse", Type: arrow.ListOf(sample)},
	}, nil)
}

var summariesSchema = arrow.NewSchema([]arrow.Field{
	{Name: "channel_index", Type: arrow.PrimitiveTypes.Uint16},
	{Name: "trig_time", Type: trigTimeType},
	{Name: "trig_frame", Type: arrow.PrimitiveTypes.Int64},
	{Name: "presamples", Type: arrow.PrimitiveTypes.Uint32},
	{Name: "samples", Type: arrow.PrimitiveTypes.Uint32},
	{Name: "pretrig_mean", Type: arrow.PrimitiveTypes.Float32},
	{Name: "peak_value", Type: arrow.PrimitiveTypes.Float32},
	{Name: "pulse_rms", Type: arrow.PrimitiveTypes.Float32},
	{Name: "pulse_average", Type: arrow.PrimitiveTypes.Float32},
	{Name: "residual_std_dev", Type: arrow.PrimitiveTypes.Float32},
	{Name: "model_coefs", Type: arrow.ListOf(arrow.PrimitiveTypes.Float64)},
}, nil)

// recordsBatch puts records of one sample type into a records record batch.
func recordsBatch(records []*DataRecord) arrow.RecordBatch {
	b := array.NewRecordBuilder(arrowMemory, recordsSchema(records[0].signed))
	defer b.Release()
	b.Reserve(len(records))
	pulses := b.Field(6).(*array.ListBuilder)
	nsamples := 0
	for _, rec := range records {
		nsamples += len(rec.data)
	}
	pulses.ValueBuilder().Reserve(nsamples)
	for _, rec := range records {
		b.Field(0).(*array.Uint16Builder).Append(uint16(rec.channelIndex))
		b.Field(1).(*array.TimestampBuilder).Append(arrow.Timestamp(rec.trigTime.UnixNano()))
		b.Field(2).(*array.Int64Builder).Append(int64(rec.trigFrame))
		b.Field(3).(*array.Uint32Builder).Append(uint32(rec.presamples))
		b.Field(4).(*array.Float32Builder).Append(rec.sampPeriod)
		b.Field(5).(*array.Float32Builder).Append(rec.voltsPerArb)
		pulses.Append(true)
		if rec.signed { // the same 16 bits, read as signed
			pulses.ValueBuilder().(*array.Int16Builder).AppendValues(rawTypeToInt16(rec.data), nil)
		} else {
			pulses.ValueBuilder().(*array.Uint16Builder).AppendValues(rawTypeToUint16(rec.data), nil)
		}
	}
	return b.NewRecordBatch()
}

// summariesBatch puts records into a summaries record batch.
func summariesBatch(records []*DataRecord) arrow.RecordBatch {
	b := array.NewRecordBuilder(arrowMemory, summariesSchema)
	defer b.Release()
	b.Reserve(len(records))
	coefs := b.Field(10).(*array.ListBuilder)
	for _, rec := range records {
		b.Field(0).(*array.Uint16Builder).Append(uint16(rec.channelIndex))
		b.Field(1).(*array.TimestampBuilder).Append(arrow.Timestamp(rec.trigTime.UnixNano()))
		b.Field(2).(*array.Int64Builder).Append(int64(rec.trigFrame))
		b.Field(3).(*array.Uint32Builder).Append(uint32(rec.presamples))
		b.Field(4).(*array.Uint32Builder).Append(uint32(len(rec.data)))
		b.Field(5).(*array.Float32Builder).Append(float32(rec.pretrigMean))
		b.Field(6).(*array.Float32Builder).Append(float32(rec.peakValue))
		b.Field(7).(*array.Float32Builder).Append(float32(rec.pulseRMS))
		b.Field(8).(*array.Float32Builder).Append(float32(rec.pulseAverage))
		b.Field(9).(*array.Float32Builder).Append(float32(rec.residualStdDev))
		coefs.Append(true)
		coefs.ValueBuilder().(*array.Float64Builder).AppendValues(rec.modelCoefs, nil)
	}
	return b.NewRecordBatch()
}

// recordsBatches puts records into one records record batch per sample type present: unsigned, then signed.
func recordsBatches(records []*DataRecord) []arrow.RecordBatch {
	var unsigned, signed []*DataRecord
	for _, rec := range records {
		if rec.signed {
			signed = append(signed, rec)
		} else {
			unsigned = append(unsigned, rec)
		}
	}
	var batches []arrow.RecordBatch
	for _, group := range [][]*DataRecord{unsigned, signed} {
		if len(group) > 0 {
			batches = append(batches, recordsBatch(group))
		}
	}
	return batches
}

// summariesBatches puts records into one summaries record batch.
func summariesBatches(records []*DataRecord) []arrow.RecordBatch {
	return []arrow.RecordBatch{summariesBatch(records)}
}

// ipcStream writes `batch` into `buf` as a complete Arrow IPC stream (schema, the batch, end-of-stream marker) and
// returns its bytes, which stay valid until `buf` is next used.
func ipcStream(buf *bytes.Buffer, batch arrow.RecordBatch) ([]byte, error) {
	buf.Reset()
	w := ipc.NewWriter(buf, ipc.WithSchema(batch.Schema()), ipc.WithAllocator(arrowMemory))
	if err := w.Write(batch); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
