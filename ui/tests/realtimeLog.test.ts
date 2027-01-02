// Tests of the realtime playground's pure helpers (src/pages/playground/realtime.ts).
import assert from "node:assert/strict";
import test from "node:test";

const {
  appendLogLine,
  appendTranscript,
  audioStreamChunkAt,
  audioStreamTicks,
  playbackStartAt,
  pcm16Base64ToFloat32,
  pcm16ChunksBase64,
  realtimeAudioFormats,
  realtimeDefaultEvent,
  realtimeEventDelta,
  realtimeOutgoingIsSessionUpdate,
  realtimeSessionExample,
  realtimeTranscriptDelta,
  renderLogLine,
  silenceChunkBase64,
} = await import("../src/pages/playground/realtime.ts");

test("the default session.update carries the declared session example", () => {
  const session = realtimeSessionExample('{"audio":{"input":{"format":{"type":"audio/pcm","rate":16000}}}}');
  assert.equal((session.audio as { input: { format: { rate: number } } }).input.format.rate, 16000);
  assert.equal(realtimeDefaultEvent("omni", session), '{"type":"session.update","model":"omni","session":{"audio":{"input":{"format":{"type":"audio/pcm","rate":16000}}}}}');
  assert.equal(realtimeDefaultEvent("omni", realtimeSessionExample(undefined)), '{"type":"session.update","model":"omni","session":{}}');
  assert.deepEqual(realtimeSessionExample("not json"), {});
  assert.deepEqual(realtimeSessionExample('["array"]'), {});
});

test("long base64 in delta and audio fields is marked, short text kept", () => {
  const long = "A".repeat(400);
  const lines = appendLogLine([], JSON.stringify({ type: "response.output_audio.delta", delta: long }));
  assert.equal(lines[0].text, `{"type":"response.output_audio.delta","delta":"<400 base64 chars>"}`);
  const short = appendLogLine([], JSON.stringify({ type: "response.text.delta", delta: "hi" }));
  assert.equal(short[0].text, '{"type":"response.text.delta","delta":"hi"}');
});

test("consecutive response.listen events collapse into one counted line", () => {
  let lines = appendLogLine([], JSON.stringify({ type: "response.listen" }));
  lines = appendLogLine(lines, JSON.stringify({ type: "response.listen" }));
  lines = appendLogLine(lines, JSON.stringify({ type: "response.listen" }));
  assert.equal(lines.length, 1);
  assert.equal(renderLogLine(lines[0]), '{"type":"response.listen"} (×3)');
  lines = appendLogLine(lines, JSON.stringify({ type: "session.created" }));
  lines = appendLogLine(lines, JSON.stringify({ type: "response.listen" }));
  assert.equal(lines.length, 3);
  assert.equal(lines[2].count, 1, "a different event in between ends the run");
});

test("the log keeps only its last 500 lines", () => {
  let lines = appendLogLine([], JSON.stringify({ type: "first" }));
  for (let i = 0; i < 600; i++) lines = appendLogLine(lines, JSON.stringify({ type: "event", i }));
  assert.equal(lines.length, 500);
  assert.ok(!lines.some((line) => line.text.includes('"first"')));
});

test("pcm16 chunks are little-endian base64 of chunkMs each", () => {
  const rate = 16000;
  const samples = new Float32Array(rate / 10).fill(0.5); // 100 ms
  const chunks = pcm16ChunksBase64(samples, rate, 100);
  assert.equal(chunks.length, 1);
  const decoded = pcm16Base64ToFloat32(chunks[0]);
  assert.equal(decoded.length, 1600);
  assert.ok(Math.abs(decoded[0] - 0.5) < 0.001);
  const silence = silenceChunkBase64(rate, 100);
  assert.ok(pcm16Base64ToFloat32(silence).every((v) => v === 0));
  const twoChunks = pcm16ChunksBase64(new Float32Array(rate / 5), rate, 100); // 200 ms
  assert.equal(twoChunks.length, 2);
});

test("audio formats are read off session.created/updated only", () => {
  const created = realtimeAudioFormats(JSON.stringify({
    type: "session.created",
    session: { audio: { input: { format: { type: "audio/pcm", rate: 16000 } }, output: { format: { type: "audio/pcm", rate: 24000 } } } },
  }));
  assert.equal(created?.input?.rate, 16000);
  assert.equal(created?.output?.rate, 24000);
  assert.equal(realtimeAudioFormats(JSON.stringify({ type: "response.listen" })), undefined);
  assert.equal(realtimeAudioFormats(JSON.stringify({ type: "session.created", session: {} }))?.input, undefined);
});

test("output audio and transcript deltas are classified", () => {
  assert.equal(realtimeEventDelta(JSON.stringify({ type: "response.output_audio.delta", delta: "AA==" })).audio, "AA==");
  assert.equal(realtimeEventDelta(JSON.stringify({ type: "response.audio.delta", delta: "BB==" })).audio, "BB==");
  const piece = realtimeTranscriptDelta(JSON.stringify({ type: "response.output_audio_transcript.delta", delta: "你好", response_id: "r1" }));
  assert.equal(piece?.text, "你好");
  assert.equal(piece?.response, "r1");
  assert.equal(realtimeTranscriptDelta(JSON.stringify({ type: "response.listen" })), undefined);
});

test("the transcript concatenates a response's deltas, one line per response", () => {
  let lines = new Map<string, string>();
  lines = appendTranscript(lines, "r1", "hello");
  lines = appendTranscript(lines, "r1", " world");
  lines = appendTranscript(lines, "r2", "second");
  assert.deepEqual([...lines.values()], ["hello world", "second"]);
});

test("a 30 s file streams in full, then 20 s of silence", () => {
  const rate = 16000;
  const samples = new Float32Array(30 * rate); // a 30 s file
  const chunks = pcm16ChunksBase64(samples, rate, 100);
  assert.equal(chunks.length, 300, "300 chunks of 100 ms");
  const total = audioStreamTicks(chunks.length, 20000, 100);
  assert.equal(total, 500, "300 file + 200 silence chunks");
  assert.equal(audioStreamChunkAt(chunks.length, total, 0), "file");
  assert.equal(audioStreamChunkAt(chunks.length, total, 299), "file");
  assert.equal(audioStreamChunkAt(chunks.length, total, 300), "silence");
  assert.equal(audioStreamChunkAt(chunks.length, total, 499), "silence");
  assert.equal(audioStreamChunkAt(chunks.length, total, 500), undefined, "the stream stops after the silence");
});

test("playback chains while buffered and re-buffers when dry", () => {
  assert.equal(playbackStartAt(1, 0), 1.5, "the first chunk waits out the initial buffer");
  assert.equal(playbackStartAt(1, 2.5), 2.5, "a chunk chains onto the previous end");
  assert.equal(playbackStartAt(5, 2.5), 5.5, "a dry buffer starts over with a fresh buffer");
  assert.equal(playbackStartAt(0, 0), 0.5, "a context at time zero still buffers");
});

test("pcm16 decoding drops a trailing odd byte instead of throwing", () => {
  const odd = Buffer.from([1, 0, 2]).toString("base64"); // 3 bytes: one sample plus half
  const decoded = pcm16Base64ToFloat32(odd);
  assert.equal(decoded.length, 1);
  assert.equal(decoded[0], 1 / 0x8000);
});

test("realtimeOutgoingIsSessionUpdate knows the session.update event", () => {
  assert.equal(realtimeOutgoingIsSessionUpdate('{"type":"session.update","session":{}}'), true);
  assert.equal(realtimeOutgoingIsSessionUpdate('{"type":"input_audio_buffer.append"}'), false);
  assert.equal(realtimeOutgoingIsSessionUpdate("not json"), false);
});
