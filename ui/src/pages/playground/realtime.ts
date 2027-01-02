// Pure helpers of the realtime playground page: shaping the event log,
// converting audio to and from the wire's PCM16 base64, and reducing the
// reply transcript. Everything here is free of the socket, the DOM and the
// AudioContext so the unit tests exercise it directly.

/**
 * realtimeSessionExample parses the operation's example_input.session, a
 * JSON object in text. Anything that is not an object leaves the default
 * empty session.
 */
export function realtimeSessionExample(raw: string | undefined): Record<string, unknown> {
  if (!raw) return {};
  try {
    const parsed: unknown = JSON.parse(raw);
    if (parsed !== null && typeof parsed === "object" && !Array.isArray(parsed)) return parsed as Record<string, unknown>;
  } catch {
    // A catalog the server let through anyway must not break the page.
  }
  return {};
}

/** realtimeDefaultEvent is the session.update the page opens with. */
export function realtimeDefaultEvent(model: string, session: Record<string, unknown>): string {
  return JSON.stringify({ type: "session.update", model, session });
}

const base64Marker = 200;

function shortenBase64(value: unknown): unknown {
  if (typeof value === "string" && value.length > base64Marker) return `<${value.length} base64 chars>`;
  return value;
}

/**
 * shapeRealtimeEvent renders one event for the log. Base64 audio in delta
 * and audio fields - hundreds of thousands of characters a second of sound -
 * is replaced by a short marker so the log stays readable; everything else
 * is the event as it came.
 */
export function shapeRealtimeEvent(raw: string): string {
  let event: unknown;
  try {
    event = JSON.parse(raw);
  } catch {
    return raw;
  }
  if (event === null || typeof event !== "object" || Array.isArray(event)) return raw;
  const shaped: Record<string, unknown> = { ...(event as Record<string, unknown>) };
  for (const key of ["delta", "audio"]) {
    if (key in shaped) shaped[key] = shortenBase64(shaped[key]);
  }
  return JSON.stringify(shaped);
}

export interface LogLine {
  text: string;
  /** Set on a collapsible line: the event type it repeats. */
  type?: string;
  count: number;
}

const collapseType = "response.listen";
const logLineLimit = 500;

/**
 * appendLogLine adds one event to the log. Consecutive events of the
 * collapsible type (response.listen, the server echoing every appended
 * chunk) merge into one line with a count; the log keeps only its last
 * logLineLimit lines.
 */
export function appendLogLine(lines: LogLine[], raw: string): LogLine[] {
  let type = "";
  try {
    const parsed: unknown = JSON.parse(raw);
    if (parsed !== null && typeof parsed === "object" && !Array.isArray(parsed)) {
      type = String((parsed as Record<string, unknown>).type ?? "");
    }
  } catch {
    type = "";
  }
  const text = shapeRealtimeEvent(raw);
  let next: LogLine[];
  const last = lines[lines.length - 1];
  if (type === collapseType && last?.type === collapseType) {
    next = [...lines.slice(0, -1), { text: last.text, type: collapseType, count: last.count + 1 }];
  } else {
    next = [...lines, { text, type: type === collapseType ? collapseType : undefined, count: 1 }];
  }
  if (next.length > logLineLimit) next = next.slice(next.length - logLineLimit);
  return next;
}

/** renderLogLine is one line's text with its collapse count. */
export function renderLogLine(line: LogLine): string {
  return line.count > 1 ? `${line.text} (×${line.count})` : line.text;
}

/**
 * pcm16ChunksBase64 converts mono float32 samples to the wire's chunks:
 * PCM16 little-endian, base64, each of chunkMs milliseconds at rate.
 */
export function pcm16ChunksBase64(samples: Float32Array, rate: number, chunkMs: number): string[] {
  const perChunk = Math.max(1, Math.round((rate * chunkMs) / 1000));
  const out: string[] = [];
  for (let start = 0; start < samples.length; start += perChunk) {
    const slice = samples.subarray(start, Math.min(start + perChunk, samples.length));
    const pcm = new Int16Array(slice.length);
    for (let i = 0; i < slice.length; i++) {
      const clamped = Math.max(-1, Math.min(1, slice[i]));
      pcm[i] = clamped < 0 ? clamped * 0x8000 : clamped * 0x7fff;
    }
    out.push(base64OfBytes(new Uint8Array(pcm.buffer)));
  }
  return out;
}

/** silenceChunkBase64 is one chunk of digital silence. */
export function silenceChunkBase64(rate: number, chunkMs: number): string {
  const perChunk = Math.max(1, Math.round((rate * chunkMs) / 1000));
  return base64OfBytes(new Uint8Array(perChunk * 2));
}

function base64OfBytes(bytes: Uint8Array): string {
  let binary = "";
  const step = 0x8000;
  for (let i = 0; i < bytes.length; i += step) {
    binary += String.fromCharCode(...bytes.subarray(i, i + step));
  }
  return btoa(binary);
}

/**
 * pcm16Base64ToFloat32 decodes the wire's PCM16 little-endian mono base64
 * back to float32 samples for playback.
 */
export function pcm16Base64ToFloat32(encoded: string): Float32Array<ArrayBuffer> {
  const binary = atob(encoded);
  // A trailing odd byte is half a sample: drop it rather than throwing.
  const even = binary.length - (binary.length % 2);
  const bytes = new Uint8Array(even);
  for (let i = 0; i < even; i++) bytes[i] = binary.charCodeAt(i);
  const pcm = new Int16Array(bytes.buffer);
  const out = new Float32Array(pcm.length);
  for (let i = 0; i < pcm.length; i++) out[i] = pcm[i] / 0x8000;
  return out;
}

export interface RealtimeFormats {
  input?: { type: string; rate: number };
  output?: { type: string; rate: number };
}

/**
 * realtimeAudioFormats reads session.audio.input/output.format of a
 * session.created or session.updated event, or undefined for any other
 * event or a session without them.
 */
export function realtimeAudioFormats(raw: string): RealtimeFormats | undefined {
  let event: { type?: string; session?: { audio?: { input?: { format?: unknown }; output?: { format?: unknown } } } };
  try {
    event = JSON.parse(raw);
  } catch {
    return undefined;
  }
  if (event?.type !== "session.created" && event?.type !== "session.updated") return undefined;
  const read = (format: unknown): { type: string; rate: number } | undefined => {
    if (format !== null && typeof format === "object" && !Array.isArray(format)) {
      const f = format as { type?: unknown; rate?: unknown };
      if (typeof f.type === "string" && typeof f.rate === "number") return { type: f.type, rate: f.rate };
    }
    return undefined;
  };
  return { input: read(event.session?.audio?.input?.format), output: read(event.session?.audio?.output?.format) };
}

const transcriptDeltaTypes = new Set(["response.output_audio_transcript.delta", "response.audio_transcript.delta"]);
const audioDeltaTypes = new Set(["response.output_audio.delta", "response.audio.delta"]);

/**
 * realtimeEventDelta classifies one event: its audio base64 when it is an
 * output-audio delta, its transcript text when it is a transcript delta.
 */
export function realtimeEventDelta(raw: string): { audio?: string; transcript?: string } {
  let event: { type?: string; delta?: unknown };
  try {
    event = JSON.parse(raw);
  } catch {
    return {};
  }
  if (typeof event?.type !== "string" || typeof event.delta !== "string") return {};
  if (audioDeltaTypes.has(event.type)) return { audio: event.delta };
  if (transcriptDeltaTypes.has(event.type)) return { transcript: event.delta };
  return {};
}

/**
 * realtimeTranscriptDelta reads one event's transcript delta and the
 * response it belongs to; undefined for any other event. Each response is a
 * line of the transcript, keyed by its response_id when the event carries
 * one.
 */
export function realtimeTranscriptDelta(raw: string): { response: string; text: string } | undefined {
  let event: { type?: string; delta?: unknown; response_id?: unknown };
  try {
    event = JSON.parse(raw);
  } catch {
    return undefined;
  }
  if (typeof event?.type !== "string" || !transcriptDeltaTypes.has(event.type) || typeof event.delta !== "string") return undefined;
  return { response: typeof event.response_id === "string" && event.response_id !== "" ? event.response_id : "", text: event.delta };
}

/**
 * appendTranscript folds one response's delta into the transcript lines:
 * one line per response, in the order they first spoke. key is the
 * response's id ("" when the events carry none: every delta continues the
 * one reply).
 */
export function appendTranscript(lines: Map<string, string>, key: string, delta: string): Map<string, string> {
  const next = new Map(lines);
  next.set(key, (next.get(key) ?? "") + delta);
  return next;
}

/**
 * playbackStartAt is when the next chunk plays: chained onto the previous
 * end while the buffer holds, or after a fresh initial buffer when playback
 * ran dry (nextStart is in the past, or nothing has played yet).
 */
export function playbackStartAt(now: number, nextStart: number, bufferSeconds = 0.5): number {
  if (nextStart <= 0 || nextStart < now) return now + bufferSeconds;
  return nextStart;
}

/**
 * audioStreamTicks is how many chunks one file stream sends: the file's own
 * chunks in full, then silence for up to silenceMs so a listening engine
 * keeps hearing a stream after the file ends.
 */
export function audioStreamTicks(fileChunks: number, silenceMs: number, chunkMs: number): number {
  return fileChunks + Math.max(0, Math.ceil(silenceMs / chunkMs));
}

/**
 * audioStreamChunkAt is what tick n of the stream sends: the file's chunk
 * while it lasts, silence until the stream's end, undefined once it stops.
 */
export function audioStreamChunkAt(fileChunks: number, totalTicks: number, tick: number): "file" | "silence" | undefined {
  if (tick >= totalTicks) return undefined;
  return tick < fileChunks ? "file" : "silence";
}

/**
 * realtimeOutgoingIsSessionUpdate reports whether an outgoing event's text
 * is a session.update, the event that configures the session.
 */
export function realtimeOutgoingIsSessionUpdate(raw: string): boolean {
  try {
    const parsed: unknown = JSON.parse(raw);
    return parsed !== null && typeof parsed === "object" && !Array.isArray(parsed)
      && (parsed as Record<string, unknown>).type === "session.update";
  } catch {
    return false;
  }
}
