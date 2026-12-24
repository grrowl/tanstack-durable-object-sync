// Frame codec (ADR-0001 D1): every frame on the wire is binary MessagePack.
//
// It natively preserves the wire-relevant value types: number incl.
// NaN/±Infinity, Uint8Array (bin), Date (timestamp extension), and bigint
// (useBigInt64). `undefined` arrives as null and -0 as 0. Values at rest use the
// tagged value codec (./codec.ts), which refuses the same values
// (assertEncodable).
//
// NOTE (deferred micro-opt): ADR-0001 D1 mentions an explicit 1-byte type tag.
// We use MessagePack's short string `t` discriminator instead; a numeric tag
// saves ~9 bytes/frame, dwarfed by row payloads, so it is deferred to M9 and
// measured rather than assumed. Flagged here rather than silently dropped.

import { decode as mpDecode, encode as mpEncode, ExtensionCodec } from "@msgpack/msgpack"
import { assertEncodable } from "./codec.ts"
import type { ClientFrame, ServerFrame } from "./frames.ts"

export type Frame = ClientFrame | ServerFrame

export interface FrameCodec {
  encode(frame: Frame): Uint8Array
  /** workerd and a browser socket both deliver binary as ArrayBuffer. */
  decode(data: ArrayBuffer | Uint8Array): Frame
}

// workerd's SqlStorage returns BLOB columns as bare ArrayBuffer. @msgpack/msgpack
// only special-cases ArrayBuffer.isView, so a bare ArrayBuffer would fall through
// to encodeMap and arrive as {} — silently (issue #27, ADR-0017). The extension
// codec is consulted before that fallthrough: encode the raw bytes, decode to
// Uint8Array so BLOBs land on the client exactly like a Uint8Array column value.
const ARRAY_BUFFER_EXT_TYPE = 0
const extensionCodec = new ExtensionCodec()
extensionCodec.register({
  type: ARRAY_BUFFER_EXT_TYPE,
  encode: (v) => (v instanceof ArrayBuffer ? new Uint8Array(v) : null),
  // Copy out of the decode buffer: `bytes` is a subarray VIEW of the whole
  // incoming frame — returning it as-is would alias the wire buffer (mutable
  // by the caller) and keep the full frame alive behind a small BLOB.
  decode: (bytes) => bytes.slice(), // Uint8Array — normalized, never back to ArrayBuffer
})

const MSGPACK_OPTS = { useBigInt64: true, extensionCodec } as const

const codec: FrameCodec = {
  encode: (frame) => {
    assertEncodable(frame)
    return mpEncode(frame, MSGPACK_OPTS)
  },
  decode: (data) => mpDecode(data, MSGPACK_OPTS) as Frame,
}

export function createFrameCodec(): FrameCodec {
  return codec
}
