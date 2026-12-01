import { log } from './log.mjs';

/**
 * Reports what worked and what did not as separate messages, one line per job and as soon
 * as the result is known. sfmc-dataloader-app reads the "Import completed:" and
 * "Import problem:" prefixes; change them there as well.
 *
 * @returns {{ completed: (text: string) => void, problem: (text: string) => void, stopped: () => void, hasProblems: () => boolean, logTotals: () => void }}
 */
function createImportOutcome() {
    let completedCount = 0;
    let problemCount = 0;
    let isStopped = false;
    return {
        completed(text) {
            completedCount++;
            log.info(`Import completed: ${text}`);
        },
        problem(text) {
            problemCount++;
            log.error(`Import problem: ${text}`);
        },
        // Only counted here: the thrown error is the message for this problem.
        stopped() {
            isStopped = true;
        },
        hasProblems: () => problemCount > 0,
        logTotals() {
            const results = completedCount + problemCount;
            // A run that stopped before it had any result only needs its own error.
            if (results === 0 || (problemCount === 0 && !isStopped)) {
                return;
            }
            log.info(`Total imports completed: ${completedCount}`);
            log.error(`Total import problems: ${problemCount + (isStopped ? 1 : 0)}`);
        },
    };
}

/**
 * Runs an import and always reports its totals, also when an error stops the run.
 *
 * @param {(outcome: ReturnType<typeof createImportOutcome>) => Promise.<void>} run
 * @returns {Promise.<boolean>} true if at least one job had a problem
 */
export async function runWithImportOutcome(run) {
    const outcome = createImportOutcome();
    try {
        await run(outcome);
    } catch (ex) {
        outcome.stopped();
        throw ex;
    } finally {
        outcome.logTotals();
    }
    return outcome.hasProblems();
}

/**
 * @param {string} label - e.g. `cred/bu DE "key"`
 * @param {readonly string[]} [filePaths] - explicitly selected files that named the key
 * @returns {string}
 */
export function describeMissingDe(label, filePaths = []) {
    const hint =
        filePaths.length > 0
            ? `The key comes from the file name (${filePaths.map((filePath) => `"${filePath}"`).join(', ')}). ` +
              'Rename the file so that it matches the External Key of the Data Extension, which can differ from its name.'
            : 'Check the External Key of the Data Extension, which can differ from its name.';
    return (
        `${label} was skipped: no Data Extension with this External Key was found in this Business Unit. ` +
        `Nothing was cleared or imported for it. ${hint}`
    );
}

/**
 * @param {string} label
 * @param {boolean} isCleared - whether the old rows were deleted before this import
 * @returns {string}
 */
export function describeUnconfirmedImport(label, isCleared) {
    return (
        `${label} was sent, but not confirmed as fully imported. ` +
        (isCleared ? 'The old rows were already deleted by the clear. ' : '') +
        'Some of the new rows may have been saved. ' +
        'See the log for details. No automatic retry or rollback.'
    );
}

/**
 * @param {string[]} labels
 * @returns {string} sentence with a leading space, or an empty string
 */
export function describeNotStarted(labels) {
    return labels.length > 0 ? ` Not started: ${labels.join(', ')}.` : '';
}
