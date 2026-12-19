// Flags: --experimental-stream-iter
'use strict';

const common = require('../common');
const assert = require('node:assert');
const { pipeTo } = require('node:stream/iter');
const { setImmediate } = require('node:timers/promises');

// When the writer detaches a view, the pipe rejects immediately. The
// write promise belongs to the pipe even if it rejects after that.
process.on('unhandledRejection', common.mustNotCall());

async function testDetachedWrite(length, late) {
  const pending = Promise.withResolvers();
  const failure = new Error('write failed');
  const chunks = Array.from({ length }, () => Uint8Array.of(1));
  const done = pipeTo(chunks, {
    write: common.mustCall((chunk) => {
      chunk.buffer.transfer();
      if (!late) pending.reject(failure);
      return pending.promise;
    }),
    fail: common.mustCall((error) => {
      assert.strictEqual(error.code, 'ERR_INVALID_STATE');
    }),
    end: common.mustNotCall(),
  });

  await assert.rejects(done, { code: 'ERR_INVALID_STATE' });
  if (late) pending.reject(failure);
  await setImmediate();
}

// A rejection without a view change must still reach the caller.
async function testWriteFailure() {
  const failure = new Error('write failed');
  const done = pipeTo([Uint8Array.of(1)], {
    write: common.mustCall(async () => { throw failure; }),
    fail: common.mustCall((reason) => assert.strictEqual(reason, failure)),
    end: common.mustNotCall(),
  });
  await assert.rejects(done, (reason) => reason === failure);
}

Promise.all([
  testDetachedWrite(1, false),
  testDetachedWrite(2, false),
  testDetachedWrite(1, true),
  testDetachedWrite(2, true),
  testWriteFailure(),
]).then(common.mustCall());
