import { build } from './engine';
import { Input, preview } from './preview';

self.onmessage = ({ data }: MessageEvent<Input>) => {
  const pattern = build(data.lines, data.choices, data.options);
  self.postMessage({ pattern });
  if (pattern) {
    self.postMessage({ preview: preview({ ...data, pattern }) });
  }
};

self.postMessage({ ready: true });
