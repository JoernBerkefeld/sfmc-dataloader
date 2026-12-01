import { createReadStream } from 'node:fs';
import path from 'node:path';

/**
 * Checks a whole file in constant memory. A UTF-8 BOM is valid UTF-8.
 *
 * @param {string} filePath
 * @returns {Promise.<boolean>}
 */
async function isUtf8File(filePath) {
    const decoder = new TextDecoder('utf-8', { fatal: true });
    const source = createReadStream(filePath);
    try {
        for await (const chunk of source) {
            decoder.decode(chunk, { stream: true });
        }
        // Reports a multi-byte character that is cut off at the end of the file.
        decoder.decode();
        return true;
    } catch (ex) {
        if (ex.code === 'ERR_ENCODING_INVALID_ENCODED_DATA') {
            return false;
        }
        throw ex;
    } finally {
        source.destroy();
    }
}

/**
 * Rejects import files that are not UTF-8, naming all of them at once. Decoding them
 * anyway would silently replace every special character. Call before any side effect.
 *
 * @param {Iterable<string>} filePaths
 * @returns {Promise.<void>}
 */
export async function assertUtf8Files(filePaths) {
    const invalid = [];
    for (const filePath of filePaths) {
        if (!(await isUtf8File(filePath))) {
            invalid.push(filePath);
        }
    }
    if (invalid.length === 0) {
        return;
    }
    throw new Error(
        [
            'Import stopped: not all files are saved as UTF-8.',
            'Special characters (such as ä, é, ł or Cyrillic letters) would be damaged. No data was changed.',
            '',
            'Files that are not UTF-8:',
            ...invalid.map((filePath) => `  - "${path.resolve(filePath)}"`),
            '',
            'How to fix this:',
            '  1. Export the data again from where it originally came from, as UTF-8.',
            '  2. Do NOT open the new file in Microsoft Excel, not even just to check it. Excel may save it automatically and damage the special characters. Use a text editor to look at it.',
            '  3. Import the new file.',
            '',
            'Do not just convert the old file to UTF-8: characters that were already lost (often shown as "?") cannot be restored.',
        ].join('\n'),
    );
}
