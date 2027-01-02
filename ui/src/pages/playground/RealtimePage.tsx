import UnsupportedModel from "./UnsupportedModel"
import SleepNotice from "./SleepNotice";
import RequestDrawer from "./RequestDrawer";
import { Button, Empty, Input, Select, Space, Tag, Typography } from "antd";
import { Button as ZButton } from "../../components/ui/button";
import { message } from "../../ui-kit/feedback";
import { useEffect, useRef, useState } from "react";
import { useSearchParams } from "react-router-dom";
import { modelsForOperation, operationOf } from "./operations";
import type { PlaygroundCatalog } from "./types";
import { useTranslation } from "react-i18next";
import {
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
  type LogLine,
} from "./realtime";

const audioChunkMS = 100;
const audioStreamSilenceMS = 20000;

// playbackSchedules collects the audio output of one connection: an
// AudioContext and the time the next chunk starts at, so chunks play back
// to back after an initial half-second buffer.
interface Playback {
  context: AudioContext;
  nextStart: number;
}

export default function RealtimePage({ catalog }: { catalog: PlaygroundCatalog }) {
  const { t } = useTranslation("playground");
  const [searchParams, setSearchParams] = useSearchParams();
  const models = modelsForOperation(catalog.models, "openai.realtime");
  const requested = searchParams.get("model") || "";
  const model = requested || models[0]?.id || "";
  const operation = operationOf(models.find((item) => item.id === model), "openai.realtime");
  const [state, setState] = useState<"disconnected" | "connecting" | "connected">("disconnected");
  const session = realtimeSessionExample(operation?.example_input?.session);
  const defaultEvent = realtimeDefaultEvent(model, session);
  const [event, setEvent] = useState(defaultEvent);
  const [lines, setLines] = useState<LogLine[]>([]);
  const [transcript, setTranscript] = useState<Map<string, string>>(new Map());
  const [inputRate, setInputRate] = useState<number>(0);
  const socketRef = useRef<WebSocket>(undefined);
  const fileRef = useRef<HTMLInputElement>(null);
  const playbackRef = useRef<Playback>(undefined);
  const outputRateRef = useRef(24000);
  const streamRef = useRef<{ timer: ReturnType<typeof setInterval> }>(undefined);
  // Whether the connection's session is configured: a session.update went
  // out on it, or the page already auto-sent the text-area event once.
  const sessionSetupRef = useRef(false);

  const stopStreaming = () => {
    if (streamRef.current) {
      clearInterval(streamRef.current.timer);
      streamRef.current = undefined;
    }
  };
  const stopPlayback = () => {
    if (playbackRef.current) {
      void playbackRef.current.context.close().catch(() => undefined);
      playbackRef.current = undefined;
    }
  };
  const stopAudio = () => { stopStreaming(); stopPlayback(); };

  useEffect(() => {
    const next = new URLSearchParams(searchParams);
    next.set("operation", "openai.realtime");
    if (model) next.set("model", model); else next.delete("model");
    if (next.toString() !== searchParams.toString()) setSearchParams(next, { replace: true });
  }, [model, searchParams, setSearchParams]);
  useEffect(() => setEvent(defaultEvent), [defaultEvent]);
  useEffect(() => () => { socketRef.current?.close(); stopAudio(); }, []);

  const playAudio = (encoded: string) => {
    if (!playbackRef.current) {
      playbackRef.current = { context: new AudioContext(), nextStart: 0 };
    }
    const playback = playbackRef.current;
    const samples = pcm16Base64ToFloat32(encoded);
    if (samples.length === 0) return;
    const rate = outputRateRef.current;
    const buffer = playback.context.createBuffer(1, samples.length, rate);
    buffer.copyToChannel(samples, 0);
    const source = playback.context.createBufferSource();
    source.buffer = buffer;
    source.connect(playback.context.destination);
    // The first chunk waits out the initial half-second buffer; later ones
    // chain onto the previous end, or restart the buffer when it ran dry.
    const start = playbackStartAt(playback.context.currentTime, playback.nextStart);
    source.start(start);
    playback.nextStart = start + samples.length / rate;
  };

  const connect = () => {
    if (!operation || !model || socketRef.current) return;
    const protocol = window.location.protocol === "https:" ? "wss:" : "ws:";
    const url = `${protocol}//${window.location.host}/api/v1/playground${operation.endpoint}?model=${encodeURIComponent(model)}`;
    setState("connecting");
    setLines([]);
    setTranscript(new Map());
    setInputRate(0);
    outputRateRef.current = 24000;
    sessionSetupRef.current = false;
    const socket = new WebSocket(url);
    socketRef.current = socket;
    socket.onopen = () => { setState("connected"); setLines((current) => [...current, { text: t("realtime.connected"), count: 1 }]); };
    socket.onmessage = (incoming) => {
      if (typeof incoming.data !== "string") {
        setLines((current) => [...current, { text: t("realtime.binaryEvent"), count: 1 }]);
        return;
      }
      const raw = incoming.data as string;
      const formats = realtimeAudioFormats(raw);
      if (formats) {
        if (formats.input?.type === "audio/pcm") setInputRate(formats.input.rate);
        if (formats.output?.type === "audio/pcm") outputRateRef.current = formats.output.rate;
      }
      const delta = realtimeEventDelta(raw);
      if (delta.audio) playAudio(delta.audio);
      const piece = realtimeTranscriptDelta(raw);
      if (piece) setTranscript((current) => appendTranscript(current, piece.response, piece.text));
      setLines((current) => appendLogLine(current, raw));
    };
    socket.onerror = () => setLines((current) => [...current, { text: t("realtime.connectionError"), count: 1 }]);
    socket.onclose = () => {
      socketRef.current = undefined;
      setState("disconnected");
      stopAudio();
      setLines((current) => [...current, { text: t("realtime.disconnected"), count: 1 }]);
    };
  };
  const disconnect = () => socketRef.current?.close();
  const send = () => {
    if (socketRef.current?.readyState !== WebSocket.OPEN) return;
    try {
      const normalized = JSON.stringify(JSON.parse(event));
      socketRef.current.send(normalized);
      if (realtimeOutgoingIsSessionUpdate(normalized)) sessionSetupRef.current = true;
      setLines((current) => [...current, { text: `> ${normalized}`, count: 1 }]);
    } catch (error) {
      void message.error(t("realtime.invalidJSON", { detail: (error as Error).message }));
    }
  };

  const sendAudioFile = async (file: File) => {
    const socket = socketRef.current;
    if (!socket || socket.readyState !== WebSocket.OPEN || inputRate <= 0) return;
    // Audio before the session is configured would be heard but never
    // answered: send the text-area event first, once per connection.
    if (!sessionSetupRef.current) {
      let normalized: string;
      try {
        normalized = JSON.stringify(JSON.parse(event));
      } catch (error) {
        void message.error(t("realtime.invalidJSON", { detail: (error as Error).message }));
        return;
      }
      sessionSetupRef.current = true;
      socket.send(normalized);
      setLines((current) => [...current, { text: `> ${normalized}`, count: 1 }]);
    }
    try {
      const encoded = await file.arrayBuffer();
      const decodeContext = new AudioContext();
      let decoded: AudioBuffer;
      try {
        decoded = await decodeContext.decodeAudioData(encoded);
      } finally {
        void decodeContext.close().catch(() => undefined);
      }
      // Downmix to mono and resample to the session's input rate in one
      // offline render.
      const frames = Math.max(1, Math.ceil((decoded.duration * inputRate)));
      const offline = new OfflineAudioContext(1, frames, inputRate);
      const source = offline.createBufferSource();
      source.buffer = decoded;
      source.connect(offline.destination);
      source.start();
      const rendered = await offline.startRendering();
      const mono = new Float32Array(rendered.length);
      rendered.copyFromChannel(mono, 0);
      const chunks = pcm16ChunksBase64(mono, inputRate, audioChunkMS);
      stopStreaming();
      setLines((current) => [...current, { text: t("realtime.sentAudio", { file: file.name }), count: 1 }]);
      // Real-time pace: one 100 ms chunk per tick, the whole file first,
      // then up to 20 s of silence so a listening engine keeps hearing a
      // stream.
      const silence = silenceChunkBase64(inputRate, audioChunkMS);
      const totalTicks = audioStreamTicks(chunks.length, audioStreamSilenceMS, audioChunkMS);
      let tick = 0;
      const timer = setInterval(() => {
        const part = audioStreamChunkAt(chunks.length, totalTicks, tick);
        if (socketRef.current !== socket || socket.readyState !== WebSocket.OPEN || part === undefined) {
          stopStreaming();
          return;
        }
        tick++;
        socket.send(JSON.stringify({ type: "input_audio_buffer.append", audio: part === "file" ? chunks[tick - 1] : silence }));
      }, audioChunkMS);
      streamRef.current = { timer };
    } catch (error) {
      void message.error(t("realtime.audioError", { detail: (error as Error).message }));
    }
  };

  if (requested && !operation) return <UnsupportedModel modelID={requested} models={catalog.models} />;
  if (!models.length) return <Empty description={t("realtime.noModels")} />;
  return <div className="playground-realtime-page">
    <Space direction="vertical" size="middle" style={{ width: "100%" }}>
      <Space wrap>
        <RequestDrawer operation={operation} model={model} body={{ type: "session.update", model, session }} onSend={(raw) => { setEvent(raw); if (socketRef.current?.readyState === WebSocket.OPEN) { socketRef.current.send(raw); if (realtimeOutgoingIsSessionUpdate(raw)) sessionSetupRef.current = true; } }} /><Select value={model} aria-label={t("realtime.modelPlaceholder")} className="playground-model-select" options={models.map((item) => ({ value: item.id, label: item.label }))} onChange={(value) => { const next = new URLSearchParams(searchParams); next.set("model", value); setSearchParams(next, { replace: true }); }} />
        <Tag color={state === "connected" ? "green" : state === "connecting" ? "blue" : "default"}>{t(`realtime.${state}`)}</Tag>
        {state === "disconnected" ? <Button type="primary" onClick={connect}>{t("realtime.connect")}</Button> : <Button danger onClick={disconnect}>{t("realtime.disconnect")}</Button>}
        {inputRate > 0 && state === "connected" ? <>
          <input ref={fileRef} type="file" accept="audio/*" style={{ display: "none" }} onChange={(pick) => {
            const file = pick.target.files?.[0];
            pick.target.value = "";
            if (file) void sendAudioFile(file);
          }} />
          <ZButton variant="secondary" onClick={() => fileRef.current?.click()}>{t("realtime.sendAudioFile")}</ZButton>
        </> : null}
      </Space>
      <SleepNotice model={models.find((item) => item.id === model)} />
      <Typography.Title level={5}>{t("realtime.outgoingEvent")}</Typography.Title>
      <Input.TextArea aria-label={t("realtime.outgoingEvent")} value={event} onChange={(change) => setEvent(change.target.value)} autoSize={{ minRows: 4 }} />
      <Button disabled={state !== "connected"} onClick={send}>{t("realtime.send")}</Button>
      {transcript.size > 0 ? <>
        <h2 className="text-body font-semibold text-fg-default">{t("realtime.transcript")}</h2>
        <pre className="playground-realtime-transcript">{[...transcript.values()].join("\n")}</pre>
      </> : null}
      <Typography.Title level={5}>{t("realtime.eventLog")}</Typography.Title>
      <pre className="playground-realtime-log">{lines.map(renderLogLine).join("\n") || t("realtime.empty")}</pre>
    </Space>
  </div>;
}
