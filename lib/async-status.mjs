import { asyncRequestResultsPath, asyncRequestStatusPath } from './import-routes.mjs';
import { log } from './log.mjs';

const POLL_INTERVAL_MS = 5000;
const PENDING_STATUSES = new Set(['Pending', 'Executing']);

/**
 * Wait for the configured polling interval.
 *
 * @returns {Promise.<void>}
 */
function sleep() {
    return new Promise((resolve) => setTimeout(resolve, POLL_INTERVAL_MS));
}

/**
 * Polls the async import status API for a single requestId until the job reaches
 * a terminal state or a status check fails.
 *
 * @param {{ rest: { get: Function } }} sdk
 * @param {string} requestId - the async request id to poll
 * @returns {Promise.<{ requestStatus?: string, hasRecordErrors?: boolean }>} the terminal state (empty if a status check failed)
 */
async function pollRequestStatus(sdk, requestId) {
    let requestStatus;
    let statusResult;
    do {
        try {
            statusResult = await sdk.rest.get(asyncRequestStatusPath(requestId));
        } catch (ex) {
            log.error(
                `Async import: status check failed for requestId ${requestId}: ${ex.message}`,
            );
            return {};
        }

        requestStatus = statusResult?.status?.requestStatus;

        if (!PENDING_STATUSES.has(requestStatus)) {
            continue;
        }

        log.info(`Async import still in progress (requestId: ${requestId}) — retrying in 5 s…`);
        await sleep();
    } while (PENDING_STATUSES.has(requestStatus));

    // "Complete" only means that processing has ended; single rows can still have failed.
    const hasRecordErrors =
        statusResult?.status?.hasErrors === true ||
        statusResult?.status?.resultStatus === 'Has Errors';
    return { requestStatus, hasRecordErrors };
}

/**
 * The message of a failed row is often only "Errors Occurred"; its reasons are in `errors`.
 *
 * @param {{ message?: string, errors?: { errorMessage?: string }[] }} item
 * @returns {string}
 */
function describeItemError(item) {
    const reasons = (item.errors ?? []).map((error) => error.errorMessage).filter(Boolean);
    return reasons.length > 0 ? reasons.join('; ') : item.message;
}

/**
 * Polls the async import status API for each requestId until the job reaches
 * a terminal state ("Complete" or "Error").  On error, including "Complete" with
 * failed rows, fetches per-row results and logs the messages of the failed rows.
 *
 * @param {{ rest: { get: Function } }} sdk
 * @param {(string|null|undefined)[]} requestIds - one per imported chunk
 * @returns {Promise.<boolean>} true if any chunk failed or completion could not be confirmed
 */
export async function pollAsyncImportCompletion(sdk, requestIds) {
    let hasError = false;
    let shouldWaitInitially = true;

    for (const requestId of requestIds) {
        if (!requestId) {
            log.error(
                'Async import: completion could not be confirmed — no requestId returned for chunk. Submitted work may still run; no rollback was performed.',
            );
            hasError = true;
            continue;
        }

        log.info(`Waiting for async import to complete (requestId: ${requestId})…`);
        if (shouldWaitInitially) {
            await sleep();
            shouldWaitInitially = false;
        }

        const { requestStatus, hasRecordErrors } = await pollRequestStatus(sdk, requestId);

        if (requestStatus === 'Complete' && !hasRecordErrors) {
            log.info(`Async import completed successfully (requestId: ${requestId}).`);
        } else if (requestStatus === 'Error' || requestStatus === 'Complete') {
            log.error(
                requestStatus === 'Error'
                    ? `Async import job failed (requestId: ${requestId}).`
                    : `Async import finished, but some rows had errors (requestId: ${requestId}).`,
            );
            hasError = true;

            let resultsResult;
            try {
                resultsResult = await sdk.rest.get(asyncRequestResultsPath(requestId));
            } catch (ex) {
                log.error(
                    `Async import: could not retrieve error details for requestId ${requestId}: ${ex.message}`,
                );
                continue;
            }

            // The API returns all results at once and ignores paging parameters.
            const results = resultsResult?.items ?? [];
            const items = results.filter((item) => item.status !== 'OK');
            for (const item of items) {
                log.error(`Import error: ${describeItemError(item)}`);
            }
            if (resultsResult?.count > results.length) {
                log.warn(
                    `Async import: Salesforce returned results for only ${results.length} of ${resultsResult.count} rows; more rows may have errors.`,
                );
            } else if (items.length === 0) {
                log.warn('Async import: no item-level error details returned by API.');
            }
        } else {
            hasError = true;
            const reason = requestStatus
                ? `unexpected status "${requestStatus}"`
                : 'no status available';
            log.error(
                `Async import: completion could not be confirmed for requestId ${requestId} (${reason}). Submitted work may still run; no rollback was performed.`,
            );
        }
    }

    return hasError;
}
