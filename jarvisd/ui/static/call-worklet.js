// Аудио-ворклеты звонка «колонка–браузер». Загружаются только со своего адреса
// (CSP script-src 'self'); звук никуда не пишется и не сохраняется.

// Вход: ресемплинг микрофона браузера в PCM16 mono 16 кГц и нарезка по 20 мс (320 отсчётов = 640 байт).
class CallInputProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.ratio = sampleRate / 16000;
    this.pos = 0;
    this.carry = new Float32Array(0);
    this.out = new Int16Array(320);
    this.outLen = 0;
  }

  process(inputs) {
    const channel = inputs[0] && inputs[0][0];
    if (!channel || channel.length === 0) return true;

    const buf = new Float32Array(this.carry.length + channel.length);
    buf.set(this.carry, 0);
    buf.set(channel, this.carry.length);

    while (this.pos + 1 < buf.length) {
      const idx = Math.floor(this.pos);
      const frac = this.pos - idx;
      const value = buf[idx] + (buf[idx + 1] - buf[idx]) * frac;
      const s = Math.max(-32768, Math.min(32767, Math.round(value * 32767)));
      this.out[this.outLen++] = s;
      if (this.outLen === this.out.length) {
        const frame = this.out;
        this.port.postMessage(frame.buffer, [frame.buffer]);
        this.out = new Int16Array(320);
        this.outLen = 0;
      }
      this.pos += this.ratio;
    }

    const drop = Math.min(Math.floor(this.pos), buf.length);
    if (drop > 0) {
      this.carry = buf.slice(drop);
      this.pos -= drop;
    } else {
      this.carry = buf;
    }
    return true;
  }
}

// Выход: jitter-буфер ~100 мс, ресемплинг входящего PCM16 16 кГц в частоту AudioContext.
class CallOutputProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this.step = 16000 / sampleRate;
    this.capacity = 16000;
    this.buf = new Float32Array(this.capacity);
    this.len = 0;
    this.pos = 0;
    this.playing = false;
    this.target = 1600;
    this.port.onmessage = (event) => {
      const data = event.data;
      if (data instanceof ArrayBuffer) this.push(new Int16Array(data));
    };
  }

  push(samples) {
    if (samples.length >= this.capacity) {
      const start = samples.length - this.capacity;
      for (let i = 0; i < this.capacity; i++) this.buf[i] = samples[start + i] / 32768;
      this.len = this.capacity;
      this.pos = 0;
    } else {
      if (this.len + samples.length > this.capacity) {
        const drop = this.len + samples.length - this.capacity;
        this.buf.copyWithin(0, drop, this.len);
        this.len -= drop;
        this.pos = Math.max(0, this.pos - drop);
      }
      for (let i = 0; i < samples.length; i++) this.buf[this.len + i] = samples[i] / 32768;
      this.len += samples.length;
    }
    if (!this.playing && this.len >= this.target) this.playing = true;
  }

  process(inputs, outputs) {
    const out = outputs[0] && outputs[0][0];
    if (!out) return true;
    out.fill(0);
    if (!this.playing) return true;
    for (let i = 0; i < out.length; i++) {
      const idx = Math.floor(this.pos);
      if (idx + 1 >= this.len) {
        // Недостача данных: ждём следующий jitter-буфер, хвост не тянем.
        this.playing = false;
        this.len = 0;
        this.pos = 0;
        return true;
      }
      const frac = this.pos - idx;
      out[i] = this.buf[idx] + (this.buf[idx + 1] - this.buf[idx]) * frac;
      this.pos += this.step;
    }
    this.consume(Math.floor(this.pos));
    return true;
  }

  consume(count) {
    if (count <= 0) return;
    const n = Math.min(count, this.len);
    this.buf.copyWithin(0, n, this.len);
    this.len -= n;
    this.pos -= n;
    if (this.pos < 0) this.pos = 0;
  }
}

registerProcessor("call-input", CallInputProcessor);
registerProcessor("call-output", CallOutputProcessor);
