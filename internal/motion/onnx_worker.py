"""Private pipe worker embedded in the onnxruntime-tagged Go backend."""

import io
import os
import sys

# Keep any native library diagnostics out of the binary protocol.
reply = os.fdopen(os.dup(1), "wb")
os.dup2(2, 1)
requests = io.BufferedReader(sys.stdin.buffer)


def fail(code):
    reply.write(code)
    reply.flush()
    sys.exit(1)


try:
    import numpy as np
    import onnxruntime as ort
except ImportError:
    fail(b"D")

INPUT = [1, 3, 640, 640]
OUTPUT = [1, 84, 8400]

try:
    options = ort.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    session = ort.InferenceSession(
        sys.argv[1], sess_options=options, providers=["CPUExecutionProvider"]
    )
    session.disable_fallback()
    if session.get_providers() != ["CPUExecutionProvider"]:
        fail(b"M")
except Exception:
    fail(b"M")

inputs, outputs = session.get_inputs(), session.get_outputs()
if (len(inputs) != 1 or len(outputs) != 1 or
        inputs[0].type != "tensor(float)" or inputs[0].shape != INPUT or
        outputs[0].type != "tensor(float)" or outputs[0].shape != OUTPUT):
    fail(b"T")

reply.write(b"K")
reply.flush()
frame = np.empty(INPUT, dtype="<f4")
while requests.readinto(frame) == frame.nbytes:
    try:
        result, = session.run(
            [outputs[0].name], {inputs[0].name: frame.astype(np.float32, copy=False)}
        )
    except Exception:
        fail(b"R")
    finally:
        frame.fill(0)
    if (not isinstance(result, np.ndarray) or result.dtype != np.float32 or
            list(result.shape) != OUTPUT):
        fail(b"T")
    reply.write(b"K")
    reply.write(np.ascontiguousarray(result, dtype="<f4"))
    reply.flush()
    del result
