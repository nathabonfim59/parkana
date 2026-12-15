import { useEffect, useRef, useState } from 'react';
import { Pattern } from './engine';
import { Input, Preview } from './preview';

interface Result {
  input: Input;
  pattern?: Pattern;
  preview?: Preview;
  warning?: string;
}
export function usePattern(enabled: boolean, input: Input) {
  const [result, setResult] = useState<Result>();
  const idle = useRef<{ worker: Worker; loadBy?: number } | null>(null);

  // Keep the worker warm between edits, including while the first chunk loads.
  useEffect(() => {
    return () => {
      idle.current?.worker.terminate();
      idle.current = null;
    };
  }, [enabled]);

  useEffect(() => {
    if (!enabled) {
      return;
    }
    const { worker, loadBy } = idle.current ?? {
      worker: new Worker(new URL('./worker.ts', import.meta.url)),
      loadBy: performance.now() + 10000,
    };
    idle.current = { worker, loadBy };
    let loading: number | undefined;
    let pattern: Pattern | undefined;
    let timer: number | undefined;
    function start() {
      if (input.lines.length) {
        idle.current = null;
        timer = window.setTimeout(timeout, 250);
        worker.postMessage(input);
      }
    }
    function stop() {
      clearTimeout(timer);
      timer = undefined;
      idle.current = null;
      detach();
      worker.terminate();
    }
    function timeout() {
      stop();
      setResult({
        input,
        pattern,
        warning: pattern
          ? 'Preview timed out. Try a narrower pattern.'
          : 'Building the pattern timed out. Select fewer or shorter lines.',
      });
    }
    function failed() {
      const warning =
        loading === undefined
          ? 'The pattern worker failed. Try fewer examples.'
          : 'The pattern engine did not load. Reload the page.';
      stop();
      setResult({ input, warning });
    }
    function receive({ data }: MessageEvent) {
      if (data.ready) {
        clearTimeout(loading);
        loading = undefined;
        idle.current = { worker };
        start();
        return;
      }
      clearTimeout(timer);
      if (data.pattern) {
        pattern = data.pattern;
        timer = window.setTimeout(timeout, 250);
      } else {
        timer = undefined;
        idle.current = { worker };
        setResult({ input, pattern, preview: data.preview });
      }
    }
    function detach() {
      clearTimeout(loading);
      worker.removeEventListener('message', receive);
      worker.removeEventListener('error', failed);
    }
    worker.addEventListener('message', receive);
    worker.addEventListener('error', failed);
    if (loadBy === undefined) {
      start();
    } else {
      // Changing examples while loading must not restart the ten-second limit.
      loading = window.setTimeout(failed, Math.max(0, loadBy - performance.now()));
    }
    return () => {
      // Cancel in-flight work on a changed input. Idle workers can be reused.
      if (timer !== undefined) {
        stop();
      } else {
        detach();
      }
    };
  }, [enabled, input]);
  return enabled && (input.lines.length || result?.input === input) ? result : undefined;
}
