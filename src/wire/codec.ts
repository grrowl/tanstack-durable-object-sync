// Tagged value codec (ADR-0001 D17).
//
// Lossless transport + at-rest encoding for values JSON cannot represent on its
// own: bigint, Date, NaN, ±Infinity, -0, undefined, and Uint8Array (plus bare
// ArrayBuffer, normalized to Uint8Array — ADR-0017). Naive `JSON.stringify`
// silently corrupts every one of these.
//
// Collision-proof by construction: special values are replaced by neutral
// placeholders in the payload, and their (path, type) is recorded in a separate
// meta list. Reconstruction walks the meta list — never the payload — so user
// data that happens to look like a tag (e.g. `{ $type: "bigint" }`) is never
// misinterpreted.

type TypeTag = "bigint" | "date" | "nan" | "inf" | "-inf" | "-0" | "undef" | "u8"

type Path = Array<string | number>

interface Envelope {
  /** Payload with special values replaced by JSON-safe placeholders. */
  d: unknown
  /** (path, type) entries for every replaced value. */
  m: Array<[Path, TypeTag]>
}

/** Throw a TypeError for a value outside the domain both codecs carry: null,
 *  undefined, boolean, number, string, bigint of 64 bits, valid Date,
 *  Uint8Array, ArrayBuffer, and arrays and plain objects of those. One rule for
 *  both, because a command's result is stored with this codec before it is sent
 *  with the binary one: a result only the send refused would leave a recorded
 *  receipt and no reply. */
export function assertEncodable(v: unknown): void {
  const refuse = (what: string): never => {
    throw new TypeError(`tanstack-durable-object-sync: cannot encode ${what}`)
  }
  if (typeof v === "function" || typeof v === "symbol") refuse(`a ${typeof v}`)
  // MessagePack writes the low 64 bits, so a wider one would arrive as another number.
  if (typeof v === "bigint" && BigInt.asIntN(64, v) !== v && BigInt.asUintN(64, v) !== v) {
    refuse("a bigint wider than 64 bits")
  }
  if (typeof v !== "object" || v === null || v instanceof Uint8Array || v instanceof ArrayBuffer) return
  if (v instanceof Date) {
    if (Number.isNaN(v.getTime())) refuse("an invalid Date")
    return
  }
  if (Array.isArray(v)) {
    for (const item of v) assertEncodable(item)
    return
  }
  // A plain object's prototype is null or the root one, of any realm.
  const proto = Object.getPrototypeOf(v) as object | null
  if (proto !== null && Object.getPrototypeOf(proto) !== null && !isExpressionNode(v)) {
    refuse(`a ${proto.constructor.name}`)
  }
  for (const k of Object.keys(v)) {
    if (k === "__proto__") refuse("a '__proto__' key")
    assertEncodable((v as Record<string, unknown>)[k])
  }
}

/** The nodes of a `where` or `orderBy` are class instances of @tanstack/db (Func,
 *  PropRef, Value). Known by their `type`, as the server knows them. */
function isExpressionNode(v: object): boolean {
  const { type } = v as { type?: unknown }
  return type === "func" || type === "ref" || type === "val"
}

/** Identify a value that JSON cannot round-trip; null if it is JSON-safe. */
function classify(v: unknown): TypeTag | null {
  switch (typeof v) {
    case "bigint":
      return "bigint"
    case "undefined":
      return "undef"
    case "number":
      if (Number.isNaN(v)) return "nan"
      if (v === Infinity) return "inf"
      if (v === -Infinity) return "-inf"
      if (Object.is(v, -0)) return "-0"
      return null
    case "object":
      if (v === null) return null
      if (v instanceof Date) return "date"
      if (v instanceof Uint8Array) return "u8"
      // workerd's SqlStorage returns BLOB columns as bare ArrayBuffer; bare
      // JSON stringifies it as {}. Normalize to bytes at emission — decodes as
      // Uint8Array, same as a Uint8Array input (ADR-0017).
      if (v instanceof ArrayBuffer) return "u8"
      return null
    default:
      return null
  }
}

function toPlaceholder(tag: TypeTag, v: unknown): unknown {
  switch (tag) {
    case "bigint":
      return (v as bigint).toString()
    case "date":
      return (v as Date).getTime()
    case "u8":
      return Array.from(v instanceof ArrayBuffer ? new Uint8Array(v) : (v as Uint8Array))
    case "-0":
      return 0
    case "nan":
    case "inf":
    case "-inf":
    case "undef":
      return null
  }
}

function fromPlaceholder(tag: TypeTag, v: unknown): unknown {
  switch (tag) {
    case "bigint":
      return BigInt(v as string)
    case "date":
      return new Date(v as number)
    case "u8":
      return new Uint8Array(v as Array<number>)
    case "nan":
      return NaN
    case "inf":
      return Infinity
    case "-inf":
      return -Infinity
    case "-0":
      return -0
    case "undef":
      return undefined
  }
}

function walk(v: unknown, path: Path, meta: Envelope["m"]): unknown {
  const tag = classify(v)
  if (tag !== null) {
    meta.push([path.slice(), tag])
    return toPlaceholder(tag, v)
  }
  if (Array.isArray(v)) {
    return v.map((item, i) => walk(item, [...path, i], meta))
  }
  if (v !== null && typeof v === "object") {
    const out: Record<string, unknown> = {}
    for (const k of Object.keys(v as Record<string, unknown>)) {
      out[k] = walk((v as Record<string, unknown>)[k], [...path, k], meta)
    }
    return out
  }
  return v
}

/** Encode any supported value to a string safe for the wire or `value TEXT`. */
export function encode(value: unknown): string {
  assertEncodable(value)
  const meta: Envelope["m"] = []
  const d = walk(value, [], meta)
  return JSON.stringify({ d, m: meta } satisfies Envelope)
}

/** Decode a string produced by `encode`, reconstructing special values. */
export function decode(text: string): unknown {
  const env = JSON.parse(text) as Envelope
  let root = env.d
  for (const [path, tag] of env.m) {
    if (path.length === 0) {
      root = fromPlaceholder(tag, root)
      continue
    }
    // Navigate to the parent of the target; placeholders never have
    // descendants in `m`, so this only traverses plain objects/arrays. Own
    // properties only: an inherited step would lead to a shared prototype.
    const own = (o: unknown, k: string | number): Record<string | number, unknown> => {
      if (!Object.hasOwn(o as object, k)) throw new TypeError("tanstack-durable-object-sync: malformed codec path")
      return o as Record<string | number, unknown>
    }
    let node: unknown = root
    for (const k of path.slice(0, -1)) node = own(node, k)[k]
    const last = path[path.length - 1]!
    const parent = own(node, last)
    parent[last] = fromPlaceholder(tag, parent[last])
  }
  return root
}
