// Flags: --experimental-stream-iter
'use strict';

const common = require('../common');
const assert = require('node:assert');
const { pipeTo, pipeToSync } = require('node:stream/iter');

// The element read by the writer can differ from the one used to
// recognize a byte batch. Shared and resizable memory must be copied.
function batchWithGetter(value, length) {
  const first = Uint8Array.of(1);
  const batch = length === 1 ? [first] : [first, Uint8Array.of(2)];
  let read = false;
  Object.defineProperty(batch, 0, {
    get() {
      if (read) return value;
      read = true;
      return first;
    },
  });
  return batch;
}

async function testReplacedView(sync, vector, length) {
  for (const buffer of [new SharedArrayBuffer(1), new ArrayBuffer(1, { maxByteLength: 2 })]) {
    const view = new Uint8Array(buffer);
    view[0] = 1;
    const batch = batchWithGetter(view, length);
    function* source() { yield batch; }
    const written = [];
    const writer = {};
    writer[sync ? 'writeSync' : 'write'] = vector ? common.mustNotCall() : (chunk) => {
      written.push(chunk);
      if (sync) return true;
    };
    if (vector) {
      writer[sync ? 'writevSync' : 'writev'] = common.mustCall((chunks) => {
        written.push(...chunks);
        if (sync) return true;
      });
    }
    const total = sync ? pipeToSync(source(), writer) : await pipeTo(source(), writer);
    view[0] = 9;
    if (buffer.resizable) buffer.resize(0);
    assert.strictEqual(total, length);
    assert.deepStrictEqual(written.map((chunk) => chunk[0]), length === 1 ? [1] : [1, 2]);
  }
}

// A getter can shrink the original array. The writer must get both
// elements of the snapshot, even across a pending write.
async function testShrinkingBatch() {
  const second = Uint8Array.of(2);
  const batch = [Uint8Array.of(1), second];
  let reads = 0;
  Object.defineProperty(batch, 1, {
    get() {
      if (++reads === 2) batch.length = 1;
      return second;
    },
  });
  async function* source() { yield batch; }
  const written = [];
  const total = await pipeTo(source(), {
    async write(chunk) { written.push(chunk[0]); },
  });
  assert.strictEqual(total, 2);
  assert.deepStrictEqual(written, [1, 2]);
}

async function testDetachedReplacement(vector) {
  const detached = Uint8Array.of(1);
  detached.buffer.transfer();
  async function* source() { yield batchWithGetter(detached, 2); }
  await assert.rejects(pipeTo(source(), {
    write: common.mustNotCall(),
    writev: vector ? common.mustNotCall() : undefined,
    fail: common.mustCall(),
    end: common.mustNotCall(),
  }), { code: 'ERR_INVALID_STATE' });
}

// Looking up the method can detach the view. A zero-byte view stays
// zero bytes long, so checking just the new length would miss this.
async function testDetachInGetter(method, size, length, fallback = false) {
  const chunk = new Uint8Array(size);
  let reading = false;
  async function* source() {
    reading = true;
    yield length === 1 ? [chunk] : [chunk, Uint8Array.of(2)];
  }
  const writer = {
    write: common.mustNotCall(),
    fail: common.mustCall(),
    end: common.mustNotCall(),
  };
  if (fallback) writer.writeSync = () => false;
  Object.defineProperty(writer, method, {
    get() {
      if (reading) chunk.buffer.transfer();
      return common.mustNotCall();
    },
  });
  await assert.rejects(pipeTo(source(), writer), { code: 'ERR_INVALID_STATE' });
}

// Backpressure must not cause a second read of a replaced element.
async function testSyncFallback() {
  const batch = [Uint8Array.of(1)];
  const total = await pipeTo(batch, {
    writeSync() {
      batch[0] = Uint8Array.of(9, 9);
      return false;
    },
    write: common.mustCall((chunk) => assert.deepStrictEqual([...chunk], [1])),
  });
  assert.strictEqual(total, 1);
}

// An empty view can also be detached during the write. Observe a
// rejected write before validating the view on fulfillment.
async function testEmptyWrite(length) {
  const chunks = () => Array.from({ length }, () => new Uint8Array(0));
  const failure = new Error('write failed');
  await assert.rejects(pipeTo(chunks(), {
    write: common.mustCall((chunk) => {
      chunk.buffer.transfer();
      return Promise.reject(failure);
    }),
  }), (error) => error === failure);

  for (const pending of [false, true]) {
    await assert.rejects(pipeTo(chunks(), {
      write: common.mustCall((chunk) => {
        chunk.buffer.transfer();
        if (pending) return Promise.resolve();
      }),
    }), { code: 'ERR_INVALID_STATE' });
  }
}

async function test() {
  for (const sync of [false, true]) {
    await testReplacedView(sync, false, 1);
    await testReplacedView(sync, false, 2);
    await testReplacedView(sync, true, 2);
  }
  await testEmptyWrite(1);
  await testEmptyWrite(2);
  await testSyncFallback();
  await testShrinkingBatch();
  await testDetachedReplacement(false);
  await testDetachedReplacement(true);
  for (const size of [0, 1]) {
    for (const length of [1, 2]) {
      await testDetachInGetter('writeSync', size, length);
      await testDetachInGetter('write', size, length);
      await testDetachInGetter('write', size, length, true);
    }
  }
  assert.strictEqual(await pipeTo([new Uint8Array(0)], {
    write: common.mustCall(),
  }), 0);
}

test().then(common.mustCall());
