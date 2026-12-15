import { detailLine, messageParts } from './message';

test('details indent valid JSON and preserve literal values', () => {
  expect(detailLine('{"message":"a, b","id":9007199254740993,"xs":[1,{}]}')).toBe(
    '{\n  "message": "a, b",\n  "id": 9007199254740993,\n  "xs": [\n    1,\n    {}\n  ]\n}'
  );
  expect(detailLine('{"bad":}')).toBe('{"bad":}');
  expect(detailLine('stack\n  trace')).toBe('stack\n  trace');
});

test('prefers top-level string messages and preserves all remaining fields', () => {
  expect(messageParts('{"msg":"other","message":"ok","order":1043,"duration_ms":94}')).toEqual({
    message: 'ok',
    extra: 'msg=other  order=1043  duration_ms=94',
  });
  expect(messageParts('{"msg":3,"log":"<img>","x":{"k":1}}')).toEqual({ message: '<img>', extra: 'msg=3  x={"k":1}' });
  expect(messageParts('level=warn err="payment failed" id=123')).toEqual({
    message: 'payment failed',
    extra: 'level=warn  id=123',
  });
});
test.each([
  'payment failed',
  '{"message":1}',
  '{"a":{"message":"ok"}}',
  'msg=hello trailing',
  'msg=hello msg=bye',
  'msg="unterminated',
  'msg=' + 'x'.repeat(16384),
])('leaves malformed or unsupported input raw', (line) => {
  expect(messageParts(line)).toBeUndefined();
});
