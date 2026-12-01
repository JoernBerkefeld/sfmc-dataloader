import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs/promises';
import path from 'node:path';
import { assertUtf8Files } from '../lib/utf8.mjs';
import { createFixtureRoot } from './fixture-root.js';

const STREAM_CHUNK_BYTES = 64 * 1024;

describe('assertUtf8Files', () => {
    for (const [name, contents] of [
        ['empty file', ''],
        ['plain ASCII', 'id\n1\n'],
        ['several scripts', 'möchten łódź Привет Ґанок 雪 😀\n'],
        ['a BOM', '\u{FEFF}id\nä\n'],
        ['a character split across read chunks', 'a'.repeat(STREAM_CHUNK_BYTES - 1) + 'ä😀\n'],
    ]) {
        it(`accepts ${name}`, async () => {
            const file = path.join(await createFixtureRoot('mcdata-utf8-'), 'ok.csv');
            await fs.writeFile(file, contents);
            await assertUtf8Files([file]);
        });
    }

    for (const [name, contents] of [
        ['Windows-1252', Buffer.from('id\nmöchten\n', 'latin1')],
        ['UTF-16 with a BOM', Buffer.from('\u{FEFF}id\nä\n', 'utf16le')],
        ['a character cut off at the end', Buffer.from('id\nä').subarray(0, -1)],
        [
            'an invalid byte after the first read chunk',
            Buffer.concat([
                Buffer.alloc(STREAM_CHUNK_BYTES * 2, 'a'),
                Buffer.from('ä\n', 'latin1'),
            ]),
        ],
    ]) {
        it(`rejects ${name}`, async () => {
            const file = path.join(await createFixtureRoot('mcdata-utf8-'), 'bad.json');
            await fs.writeFile(file, contents);
            await assert.rejects(assertUtf8Files([file]), /not all files are saved as UTF-8/);
        });
    }

    it('reports a missing file as such, not as an encoding problem', async () => {
        const file = path.join(await createFixtureRoot('mcdata-utf8-'), 'missing.csv');
        await assert.rejects(assertUtf8Files([file]), { code: 'ENOENT' });
    });
});
