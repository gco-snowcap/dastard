# ZMQ Messages of Triggered Records

Dastard publishes triggered records on ZMQ PUB ports as Arrow record batches: full records on the records
port (base port + 2, 5502 by default) and summaries on the summaries port (base port + 4, 5504). Every message
is one frame: a complete [Arrow IPC stream](https://arrow.apache.org/docs/format/Columnar.html#ipc-streaming-format)
(schema, one record batch, end-of-stream marker) holding the records of every channel from one data block, one row
per record. Any Arrow library reads it, e.g. `pyarrow.ipc.open_stream(frame).read_all()`, and a subscriber needs
no earlier message to read it. Messages carry no topic: a subscriber subscribes to everything (`b""`) and selects
channels by the `channel_index` column, e.g. with `pyarrow.compute.is_in`.

A records batch holds one sample type, so a data block whose channels differ (Lancero's error channels are
signed, its feedback channels unsigned) is published as two messages, unsigned samples first.

## Records port

| column | Arrow type | meaning |
|---|---|---|
| `channel_index` | uint16 | the channel |
| `trig_time` | timestamp[ns, UTC] | when the record was triggered |
| `trig_frame` | int64 | the frame number of the trigger |
| `presamples` | uint32 | samples before the trigger |
| `sample_period` | float32 | seconds between samples |
| `volts_per_arb` | float32 | physical units ("volts") per raw unit |
| `pulse` | list\<uint16\>, or list\<int16\> for signed data | the raw samples |

## Summaries port

| column | Arrow type | meaning |
|---|---|---|
| `channel_index` | uint16 | the channel |
| `trig_time` | timestamp[ns, UTC] | when the record was triggered |
| `trig_frame` | int64 | the frame number of the trigger |
| `presamples` | uint32 | samples before the trigger |
| `samples` | uint32 | samples in the record |
| `pretrig_mean` | float32 | mean of the pretrigger samples |
| `peak_value` | float32 | peak of the pulse above the pretrigger mean |
| `pulse_rms` | float32 | rms of the pulse |
| `pulse_average` | float32 | mean of the pulse |
| `residual_std_dev` | float32 | standard deviation of the projection residual |
| `model_coefs` | list\<float64\> | the projection coefficients |
