import { OpenWatchError } from "../error.js";
import { DEFAULT_MAX_BUFFER_FRAMES, Vp9ReplayBuffer } from "../vp9.js";

export class SendLog {
  readonly replay = new Vp9ReplayBuffer();
  private nextImageSeq = 0;
  private readonly startedAt = performance.now();
  private readonly timestamps = new Map<number, number>();
  private lastMs = -1;

  elapsedMs(): number {
    return Math.floor(performance.now() - this.startedAt);
  }

  private recordTime(seq: number, tMs: number): void {
    this.lastMs = tMs;
    this.timestamps.set(seq, tMs);
    this.timestamps.delete(seq - DEFAULT_MAX_BUFFER_FRAMES);
  }

  vp9(bytes: Uint8Array, tMs = Math.max(this.lastMs + 1, this.elapsedMs())) {
    if (this.nextImageSeq)
      throw new OpenWatchError("cannot mix images and VP9 on one stream", "invalid_config");
    if (!Number.isSafeInteger(tMs) || tMs <= this.lastMs) {
      throw new OpenWatchError("t_ms must be a strictly increasing integer", "invalid_config");
    }
    const seq = this.replay.push(bytes, tMs);
    this.recordTime(seq, tMs);
    return { seq, tMs };
  }

  image(): number {
    if (this.nextImageSeq === 0 && this.timestamps.size)
      throw new OpenWatchError("cannot mix images and VP9 on one stream", "invalid_config");
    const seq = this.nextImageSeq++;
    this.recordTime(seq, this.elapsedMs());
    return seq;
  }

  attemptedImages(queued: number): number {
    return this.nextImageSeq - queued;
  }

  resultTime(seq: number): number {
    return (this.timestamps.get(seq) ?? this.elapsedMs()) / 1000;
  }
}
