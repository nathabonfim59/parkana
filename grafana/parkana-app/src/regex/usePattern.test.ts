import { act, renderHook } from '@testing-library/react';
import { usePattern } from './usePattern';

class FakeWorker extends EventTarget {
  postMessage = jest.fn();
  terminate = jest.fn();
  send(data: unknown) {
    act(() => {
      this.dispatchEvent(new MessageEvent('message', { data }));
    });
  }
}

const original = global.Worker;
const workers: FakeWorker[] = [];
const empty = { lines: [] as string[], choices: {}, options: {}, pool: [] };
const sample = { ...empty, lines: ['payment failed in 412 ms'] };
const advance = (ms: number) =>
  act(() => {
    jest.advanceTimersByTime(ms);
  });

beforeEach(() => {
  jest.useFakeTimers();
  global.Worker = jest.fn(() => {
    const worker = new FakeWorker();
    workers.push(worker);
    return worker;
  }) as unknown as typeof Worker;
});

afterEach(() => {
  global.Worker = original;
  workers.length = 0;
  jest.useRealTimers();
});

test('field mode warms up before selection and a slow worker load costs no build time', () => {
  const { rerender, result } = renderHook(({ enabled, input }) => usePattern(enabled, input), {
    initialProps: { enabled: false, input: empty },
  });
  expect(workers).toHaveLength(0);
  rerender({ enabled: true, input: empty });
  expect(workers).toHaveLength(1);
  const [worker] = workers;
  rerender({ enabled: true, input: sample });
  advance(1500);
  expect(worker.terminate).not.toHaveBeenCalled();
  expect(worker.postMessage).not.toHaveBeenCalled();
  worker.send({ ready: true });
  expect(worker.postMessage).toHaveBeenCalledWith(sample);
  advance(249);
  expect(result.current).toBeUndefined();
  advance(1);
  expect(worker.terminate).toHaveBeenCalledTimes(1);
  expect(result.current?.warning).toMatch(/Building the pattern timed out/);
});

test('a stalled worker terminates ten seconds after launch, even if the selection changes', () => {
  const { rerender, result } = renderHook((input) => usePattern(true, input), { initialProps: empty });
  const [worker] = workers;
  advance(8000);
  rerender(sample);
  advance(1999);
  expect(worker.terminate).not.toHaveBeenCalled();
  expect(result.current).toBeUndefined();
  advance(1);
  expect(worker.terminate).toHaveBeenCalledTimes(1);
  expect(result.current?.input).toBe(sample);
  expect(result.current?.warning).toBe('The pattern engine did not load. Reload the page.');
  worker.send({ ready: true });
  expect(worker.postMessage).not.toHaveBeenCalled();
});

test('an idle worker waits for input and the preview gets a separate deadline', () => {
  const { rerender, result } = renderHook((input) => usePattern(true, input), { initialProps: empty });
  const [worker] = workers;
  worker.send({ ready: true });
  advance(11000);
  expect(worker.terminate).not.toHaveBeenCalled();
  expect(worker.postMessage).not.toHaveBeenCalled();
  rerender(sample);
  expect(worker.postMessage).toHaveBeenCalledWith(sample);
  advance(249);
  worker.send({ pattern: { fields: ['duration_ms'] } });
  advance(249);
  expect(worker.terminate).not.toHaveBeenCalled();
  advance(1);
  expect(worker.terminate).toHaveBeenCalledTimes(1);
  expect(result.current?.warning).toMatch(/Preview timed out/);
  expect(result.current?.pattern?.fields).toEqual(['duration_ms']);
});

test('reuse a finished worker, cancel an obsolete job and release the next worker on exit', () => {
  const { rerender, result, unmount } = renderHook((input) => usePattern(true, input), { initialProps: sample });
  const [worker] = workers;
  worker.send({ ready: true });
  worker.send({ pattern: { fields: [] } });
  worker.send({ preview: { matches: [] } });
  advance(500);
  expect(result.current?.preview?.matches).toEqual([]);
  rerender({ ...sample });
  expect(worker.postMessage).toHaveBeenCalledTimes(2);
  rerender(empty);
  expect(worker.terminate).toHaveBeenCalledTimes(1);
  expect(workers).toHaveLength(2);
  rerender(sample);
  workers[1].send({ ready: true });
  expect(workers[1].postMessage).toHaveBeenCalledWith(sample);
  unmount();
  expect(workers[1].terminate).toHaveBeenCalledTimes(1);
});
