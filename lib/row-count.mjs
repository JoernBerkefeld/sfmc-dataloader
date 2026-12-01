import { rowsetGetPath } from './import-routes.mjs';
import { log } from './log.mjs';

/**
 * Fetch the total row count for a Data Extension without downloading all rows.
 * Uses a pagesize=1 request so only the `count` metadata is transferred.
 * Returns `null` if the count cannot be determined (e.g. permissions error).
 *
 * @param {{ rest: { get: (path: string) => Promise.<any> } }} sdk
 * @param {string} deKey - DE external key
 * @returns {Promise.<number|null>}
 */
export async function getDeRowCount(sdk, deKey) {
    try {
        const result = await sdk.rest.get(`${rowsetGetPath(deKey)}?$page=1&$pagesize=1`);
        return result?.count ?? 0;
    } catch (ex) {
        log.warn(`Could not retrieve row count for DE "${deKey}": ${ex.message}`);
        return null;
    }
}

/**
 * Checks whether a Data Extension key is unknown to the Business Unit. The rowset route is
 * used because it also finds shared Data Extensions, which the SOAP list of a child BU omits.
 * Only the exact "not found" response counts: permission, network or other errors do not
 * prove that the key is missing.
 *
 * @param {{ rest: { get: (path: string) => Promise.<any> } }} sdk
 * @param {string} deKey - DE external key
 * @returns {Promise.<boolean>}
 */
export async function isDeMissing(sdk, deKey) {
    try {
        await sdk.rest.get(`${rowsetGetPath(deKey)}?$page=1&$pagesize=1`);
        return false;
    } catch (ex) {
        return ex.response?.status === 404 && Number(ex.response.data?.errorcode) === 30_003;
    }
}
