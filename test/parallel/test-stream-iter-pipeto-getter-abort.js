// Flags: --experimental-stream-iter
'use strict';

const common = require('../common');
const assert = require('node:assert');
const { from, pipeTo } = require('node:stream/iter');

// The first method lookup happens before the pipe starts listening for
// aborts. Never start a read that might keep the aborted pipe pending.
async function testSetup(method, preventFail = false) {
  const ac = new AbortController();
  const reason = new Error('aborted during setup');
  const source = {
    [Symbol.asyncIterator]() { return this; },
    next: common.mustNotCall(),
  };
  const writer = {
    write: common.mustNotCall(),
    end: common.mustNotCall(),
    fail: preventFail ? common.mustNotCall() :
      common.mustCall((error) => assert.strictEqual(error, reason)),
    get [method]() {
      ac.abort(reason);
      return undefined;
    },
  };
  await assert.rejects(pipeTo(source, writer, { signal: ac.signal, preventFail }),
                       (error) => error === reason);
}

// The iterator can abort the pipe as it is acquired. Close it once,
// keeping the abort reason even if cleanup rejects.
async function testIteratorSetup(...transforms) {
  const ac = new AbortController();
  const reason = new Error('aborted while getting the iterator');
  const source = from('data');
  const events = [];
  source[Symbol.asyncIterator] = () => {
    ac.abort(reason);
    return {
      next() {
        events.push('read');
        return { done: true };
      },
      async return() {
        events.push('return');
        throw new Error('cleanup failed');
      },
    };
  };
  const writer = {
    write: common.mustNotCall(),
    end: common.mustNotCall(),
    fail: common.mustCall((error) => assert.strictEqual(error, reason)),
  };
  await assert.rejects(pipeTo(source, ...transforms, writer, { signal: ac.signal }),
                       (error) => error === reason);
  assert.deepStrictEqual(events, ['return']);
}

// A method getter can abort a pipe during the lookup. Checking just the
// rejection can miss a write that started after abort() returned.
async function testAbortInGetter(method, length) {
  const ac = new AbortController();
  const reason = new Error('aborted');
  let reading = false;
  let called = false;
  async function* source() {
    reading = true;
    yield Array.from({ length }, () => Uint8Array.of(1));
  }
  const writer = { write: common.mustNotCall(), end: common.mustNotCall() };
  if (method === 'writevSync') writer.writev = common.mustNotCall();
  Object.defineProperty(writer, method, {
    get() {
      if (reading) ac.abort(reason);
      return () => { called = true; };
    },
  });
  await assert.rejects(pipeTo(source(), writer, { signal: ac.signal }),
                       (error) => error === reason);
  assert.strictEqual(called, false);
}

Promise.all([
  testSetup('writeSync'),
  testSetup('writev'),
  testSetup('writevSync'),
  testSetup('endSync'),
  testSetup('writeSync', true),
  testIteratorSetup(),
  testIteratorSetup((chunks) => chunks),
  testAbortInGetter('write', 1),
  testAbortInGetter('write', 2),
  testAbortInGetter('writeSync', 1),
  testAbortInGetter('writeSync', 2),
  testAbortInGetter('writev', 2),
  testAbortInGetter('writevSync', 2),
]).then(common.mustCall());
