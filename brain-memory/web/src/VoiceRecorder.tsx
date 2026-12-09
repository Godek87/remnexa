import { useEffect, useRef, useState } from "react";
import { Mic, Square } from "lucide-react";
import { MAX_AUDIO } from "./voice-api";

export function VoiceRecorder({
  disabled,
  onAudio,
  onError,
  onActive,
}: {
  disabled: boolean;
  onActive: (active: boolean) => void;
  onAudio: (audio: Blob) => void;
  onError: (message: string) => void;
}) {
  const [recording, setRecording] = useState(false);
  const [waiting, setWaiting] = useState(false);
  const [seconds, setSeconds] = useState(0);
  const recorder = useRef<MediaRecorder | null>(null);
  const stream = useRef<MediaStream | null>(null);
  const alive = useRef(true);
  const accepted = useRef(false);
  const timer = useRef<ReturnType<typeof setInterval> | null>(null);
  function release() {
    if (timer.current) clearInterval(timer.current);
    timer.current = null;
    for (const track of stream.current?.getTracks() ?? []) {
      track.onended = null;
      track.stop();
    }
    stream.current = null;
  }
  function stop(keep: boolean) {
    accepted.current = keep;
    if (recorder.current?.state === "recording") recorder.current.stop();
    release();
    if (alive.current) {
      setRecording(false);
      onActive(false);
    }
  }
  useEffect(
    () => () => {
      alive.current = false;
      stop(false);
    },
    [],
  );
  async function start() {
    setWaiting(true);
    onActive(true);
    accepted.current = false;
    try {
      if (
        !navigator.mediaDevices?.getUserMedia ||
        typeof MediaRecorder === "undefined" ||
        !MediaRecorder.isTypeSupported("audio/webm")
      )
        throw new Error(
          "This browser cannot record WebM audio. Upload a WAV, MP3 or WebM file instead.",
        );
      const media = await navigator.mediaDevices.getUserMedia({ audio: true });
      if (!alive.current) {
        media.getTracks().forEach((t) => t.stop());
        return;
      }
      stream.current = media;
      const device = new MediaRecorder(media, {
        mimeType: "audio/webm",
        audioBitsPerSecond: 64000,
      });
      recorder.current = device;
      const chunks: Blob[] = [];
      let bytes = 0;
      const began = performance.now();
      const interrupt = () => {
        stop(false);
        if (alive.current)
          onError(
            "Recording was interrupted. The incomplete draft was discarded; record again or upload a complete file.",
          );
      };
      media.getTracks().forEach((t) => {
        t.onended = interrupt;
      });
      device.onerror = interrupt;
      device.ondataavailable = (event) => {
        bytes += event.data.size;
        if (bytes > MAX_AUDIO) {
          interrupt();
          return;
        }
        if (event.data.size) chunks.push(event.data);
      };
      device.onstop = () => {
        release();
        if (
          alive.current &&
          accepted.current &&
          bytes > 0 &&
          bytes <= MAX_AUDIO
        )
          onAudio(new Blob(chunks, { type: "audio/webm" }));
        chunks.length = 0;
      };
      device.start(1000);
      setSeconds(0);
      setRecording(true);
      timer.current = setInterval(() => {
        const elapsed = Math.floor((performance.now() - began) / 1000);
        setSeconds(elapsed);
        if (elapsed >= 300) stop(true);
      }, 250);
    } catch (error) {
      release();
      if (alive.current) onActive(false);
      if (alive.current)
        onError(
          error instanceof DOMException && error.name === "NotAllowedError"
            ? "Microphone permission denied. Nothing was recorded. You can upload an existing file."
            : error instanceof Error
              ? error.message
              : "Microphone unavailable. Nothing was recorded.",
        );
    } finally {
      if (alive.current) setWaiting(false);
    }
  }
  return (
    <div className="voice-record-controls">
      <button
        className={recording ? "primary recording" : "secondary"}
        disabled={disabled || waiting}
        onClick={() => (recording ? stop(true) : void start())}
      >
        {recording ? <Square size={16} /> : <Mic size={16} />}
        {recording
          ? "Stop recording"
          : waiting
            ? "Waiting for microphone…"
            : "Record voice"}
      </button>
      {recording && (
        <span role="status">Recording · {seconds}s / 300s · not saved</span>
      )}
    </div>
  );
}
