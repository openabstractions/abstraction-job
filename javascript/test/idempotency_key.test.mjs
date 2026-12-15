// The generated key function of a definition with keyed methods
// (RULINGS-2026-11-24-generated-only-2.md, 2): the random form is 32 base64url
// characters from 24 random bytes. From javascript/: node --test test/
import '../../../abstraction-identity/javascript/test/runtime-isolation.mjs';
import assert from 'node:assert/strict';
import test from 'node:test';
import {newIdempotencyKey} from '../js/abstraction/job/acceptance/index.mjs';

test('a random key is 32 base64url characters and fresh', () => {
  const key = newIdempotencyKey();
  assert.match(key, /^[A-Za-z0-9_-]{32}$/);
  assert.notEqual(key, newIdempotencyKey());
});
