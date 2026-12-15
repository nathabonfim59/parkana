// Backfill an hour and continue at one order every five seconds.
import { setTimeout as sleep } from 'node:timers/promises';

process.on('SIGTERM', () => process.exit(0));

const services = ['gateway', 'checkout', 'payments', 'inventory', '通知 / 50% #?', 'auth'];
async function send(first, count) {
  const now = Date.now();
  const streams = new Map();
  for (let i = first; i < first + count; i++) {
    const time = now - (first + count - i) * 5000;
    for (const [index, service_name] of services.entries()) {
      const timeout = service_name === 'payments' && i > 360 && i % 7 === 0;
      const level = timeout || i % (101 + index * 5) === 0 ? 'error' : i % 15 === 0 ? 'warn' : 'info';
      const key = service_name + '/' + level;
      if (!streams.has(key)) {
        streams.set(key, { stream: { service_name, level }, values: [] });
      }
      const line = JSON.stringify({
        message: timeout ? 'card gateway timeout' : level === 'error' ? 'order failed' : level === 'warn' ? 'retry' : 'ok',
        order: i,
        duration_ms: timeout ? 2500 : 50 + (i * 37 + index) % 150,
      });
      streams.get(key).values.push([String(time + index * 50) + '123000', line, { trace_id: 'sample-' + time }]);
    }
  }
  const response = await fetch(new URL('/loki/api/v1/push', process.argv[2]), {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ streams: Array.from(streams.values()) }),
    signal: AbortSignal.timeout(30000),
  });
  if (!response.ok) {
    throw new Error('Parkana rejected samples. ' + (await response.text()));
  }
}

await send(0, 720);
for (let i = 720; ; i++) {
  await sleep(5000);
  await send(i, 1);
}
