import { readFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import process from 'node:process';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import SDK from 'sfmc-sdk';
import {
    loadProjectConfig,
    parseCredBu,
    resolveCredentialAndMid,
    buildSdkAuthObject,
    buildSdkOptions,
} from './config.mjs';
import { dataDirectoryForBu } from './paths.mjs';
import { createBackupPathGuard, exportDataExtensionToFile } from './export-de.mjs';
import { findImportCandidates, formatFromExtension, resolveImportSet } from './file-resolve.mjs';
import { resolveExplicitImportBasename } from './filename.mjs';
import { MAX_OBJECTS_PER_BATCH } from './batch.mjs';
import { importRowsStreamingForDe, warnIfImportCountUnexpected } from './import-de.mjs';
import { pollAsyncImportCompletion } from './async-status.mjs';
import { clearDataExtensionRows } from './clear-de.mjs';
import { confirmClearBeforeImport } from './confirm-clear.mjs';
import { getDeRowCount } from './row-count.mjs';
import { multiBuExport } from './multi-bu-export.mjs';
import { crossBuImport } from './cross-bu-import.mjs';
import { initDebugLogger } from './debug-logger.mjs';
import { runMcdataInit } from './init-project.mjs';
import { preflightImportPaths, streamRowsFromImportPaths } from './read-rows.mjs';

/**
 * Freeze every selected set before validating or creating any backup.
 *
 * @param {Map<string, string[]>} candidatesByKey
 * @param {boolean} isSkipEmptyLines
 * @param {object} [selectionOptions] - selection intent passed to resolveImportSet
 */
async function prepareImportSets(candidatesByKey, isSkipEmptyLines, selectionOptions) {
    const selected = [];
    for (const [deKey, candidates] of candidatesByKey) {
        const { paths } = await resolveImportSet(candidates, selectionOptions);
        if (paths.length === 0) {
            throw new Error(`No resolvable import files for DE "${deKey}".`);
        }
        const format = formatFromExtension(paths[0]);
        if (!format) {
            throw new Error(`Cannot determine import format for "${paths[0]}".`);
        }
        selected.push(Object.freeze({ deKey, paths: Object.freeze([...paths]), format }));
    }
    const prepared = new Map();
    for (const { deKey, paths, format } of selected) {
        try {
            prepared.set(
                deKey,
                await preflightImportPaths(paths, format, { skipEmptyLines: isSkipEmptyLines }),
            );
        } catch (ex) {
            throw new Error(
                `Import validation failed for DE "${deKey}" (${paths.join(', ')}): ${ex.message}`,
                { cause: ex },
            );
        }
    }
    return prepared;
}
import { log, setDebugLogger, formatTime } from './log.mjs';

/**
 * Attach invocation context without describing async submissions as completed imports.
 *
 * @param {Error} cause
 * @param {string} deKey
 * @param {string} clearStatus
 * @param {string[]} priorSources
 * @returns {Error}
 */
function importFailure(cause, deKey, clearStatus, priorSources) {
    return new Error(
        `Import stopped for DE "${deKey}"; CLEAR status: ${clearStatus}. ` +
            `Prior source jobs submitted: ${priorSources.length}` +
            (priorSources.length ? ` (${priorSources.join(', ')})` : '') +
            '. Prior submissions may have changed data; async acceptance is not completion. ' +
            `No automatic retry or rollback. ${cause.message}`,
        { cause },
    );
}

/**
 * @param {string|undefined} raw
 * @returns {number|undefined}
 */
function parseOptionalPositiveInt(raw) {
    if (raw === undefined || raw === '') {
        return;
    }
    const n = Number(raw);
    if (!Number.isFinite(n) || n < 1) {
        throw new Error(`Invalid --max-rows-per-file: ${raw} (expect positive integer)`);
    }
    return Math.floor(n);
}

/**
 * @returns {string} semver from this package's package.json
 */
function readCliPackageVersion() {
    const injected = globalThis.__sfmc_dataloader_version__;
    if (typeof injected === 'string' && injected.length > 0) {
        return injected;
    }
    const packagePath = path.join(
        path.dirname(fileURLToPath(import.meta.url)),
        '..',
        'package.json',
    );
    const package_ = JSON.parse(readFileSync(packagePath, 'utf8'));
    return typeof package_.version === 'string' ? package_.version : '';
}

function printHelp() {
    console.log(`mcdata - SFMC Data Extension export/import

Usage:
  mcdata init [options]
  mcdata export <credential>/<bu> --de <key> [--de <key> ...] [options]
  mcdata export --from <cred>/<bu> [--from <cred>/<bu> ...] --de <key> [--de <key> ...] [options]
  mcdata import <credential>/<bu> (--de <key> ... | --file <path> ...) [options]
  mcdata import --from <cred>/<bu> --to <cred>/<bu> [--to <cred>/<bu> ...] --de <key> ... [options]
  mcdata import --to <cred>/<bu> [--to <cred>/<bu> ...] --file <path> [--file <path> ...] [options]

Options:
  --version               Print version and exit
  -p, --project <dir>     Project root (default: cwd)
  --format <csv|tsv|json> Export file format (default: csv); ignored for imports
  --json-pretty           Pretty-print JSON on export
  --git                   Stable filenames: <key>.mcdata.<ext> (no timestamp)
  --max-rows-per-file <n> Split exports into multiple files after N data rows (optional)
  --debug                 Write API requests/responses to ./logs/data/*.log

Init options:
  --credential <name>     Credential name (e.g. MyOrg)
  --client-id <id>        Installed package client ID
  --client-secret <sec>   Installed package client secret
  --auth-url <url>        Auth URL (e.g. https://<tenantsubdomain>.auth.marketingcloudapis.com/)
  --enterprise-id <mid>   Enterprise MID (parent account ID)
  -y, --yes               Overwrite existing .mcdatarc.json / .mcdata-auth.json without prompt

Import options:
  --mode <upsert|insert>  Row write mode (default: upsert; async REST bulk API)
  --backup-before-import  Export target DE data as a timestamped backup before import (no prompt)
  --no-backup-before-import  Skip the backup prompt even in interactive (TTY) sessions
  --skip-empty-lines      Skip blank/empty-cell CSV/TSV records (default: true)
  --no-skip-empty-lines   Preserve interior empty records; file-bottom cleanup stays enabled
  --clear-before-import   SOAP ClearData before import (destructive; see below)
  --i-accept-clear-data-risk  Non-interactive acknowledgement for --clear-before-import

Multi-BU options:
  --from <cred>/<bu>      Export: source BU (repeatable for multiple sources)
                          Import (API mode): single source BU (use with --to and --de)
  --to <cred>/<bu>        Import: target BU (repeatable for multiple targets)
                          Import (file mode): use with --file only (no --from needed)

Config files:
  .mcdevrc.json / .mcdev-auth.json       mcdev layout (wins when both pairs present)
  .mcdatarc.json / .mcdata-auth.json     standalone mcdata layout (created by mcdata init)

Notes:
  Exports are written under ./data/<credential>/<bu>/ using ".mcdata." in the filename.
  Import with --de resolves the latest matching export (csv/tsv/json), including multi-part partN files.
  Import with --file accepts export names or literal <key>.csv, <key>.tsv, or <key>.json.
  Plain names preserve dots/partN; .mcdata markers retain legacy interpretation.
  Multiple runs/formats or duplicate unnumbered inputs for one key are rejected.
  Import format is auto-detected from file extension (.csv, .tsv, .json).
  Cross-BU import stores a download file in each target BU's data directory.

Clear data warning:
  --clear-before-import deletes ALL existing rows in the target DE(s) before upload.
  Interactive: type YES when prompted. CI: also pass --i-accept-clear-data-risk.
`);
}

/**
 * @param {string[]} argv
 * @returns {Promise.<number>} exit code
 */
export async function main(argv) {
    let values;
    let positionals;
    try {
        const parsed = parseArgs({
            args: argv.slice(2),
            allowPositionals: true,
            strict: true,
            options: {
                project: { type: 'string', short: 'p' },
                format: { type: 'string' },
                de: { type: 'string', multiple: true },
                file: { type: 'string', multiple: true },
                from: { type: 'string', multiple: true },
                to: { type: 'string', multiple: true },
                git: { type: 'boolean', default: false },
                mode: { type: 'string' },
                'backup-before-import': { type: 'boolean', default: false },
                'no-backup-before-import': { type: 'boolean', default: false },
                'skip-empty-lines': { type: 'boolean', default: false },
                'no-skip-empty-lines': { type: 'boolean', default: false },
                'clear-before-import': { type: 'boolean', default: false },
                'i-accept-clear-data-risk': { type: 'boolean', default: false },
                'json-pretty': { type: 'boolean', default: false },
                debug: { type: 'boolean', default: false },
                help: { type: 'boolean', short: 'h', default: false },
                version: { type: 'boolean', default: false },
                credential: { type: 'string' },
                'client-id': { type: 'string' },
                'client-secret': { type: 'string' },
                'auth-url': { type: 'string' },
                'enterprise-id': { type: 'string' },
                yes: { type: 'boolean', short: 'y', default: false },
                'max-rows-per-file': { type: 'string' },
            },
        });
        values = parsed.values;
        positionals = parsed.positionals;
    } catch (ex) {
        log.error(ex.message);
        printHelp();
        return 1;
    }

    if (values.help) {
        printHelp();
        return 0;
    }
    if (values.version) {
        console.log(readCliPackageVersion());
        return 0;
    }
    if (positionals.length === 0) {
        printHelp();
        return 1;
    }

    const sub = positionals[0];
    const credBuRaw = positionals[1]; // May be undefined when --from/--to flags are used

    const projectRoot = path.resolve(values.project ?? process.cwd());

    // ── init ─────────────────────────────────────────────────────────────────
    if (sub === 'init') {
        return runMcdataInit({
            projectRoot,
            isTTY: process.stdin.isTTY === true,
            credential: values.credential,
            clientId: values['client-id'],
            clientSecret: values['client-secret'],
            authUrl: values['auth-url'],
            enterpriseId: values['enterprise-id'],
            yes: values.yes,
        });
    }

    const fmt = values.format ?? 'csv';
    if (!['csv', 'tsv', 'json'].includes(fmt)) {
        log.error(`Invalid --format: ${fmt}`);
        return 1;
    }

    const backupBeforeImport = values['backup-before-import']
        ? true
        : values['no-backup-before-import']
          ? false
          : undefined;

    const isUseGit = values.git === true;
    const fromFlags = values.from ?? [];
    const toFlags = values.to ?? [];
    const hasFrom = fromFlags.length > 0;
    const hasTo = toFlags.length > 0;
    const hasPositional = !!credBuRaw;

    // Initialize debug logger if --debug flag is set
    /**
     * @type {import('./debug-logger.mjs').DebugLogger|null}
     */
    const logger = values.debug
        ? initDebugLogger(projectRoot, readCliPackageVersion(), argv)
        : null;
    if (logger) {
        setDebugLogger(logger);
        // Written directly to stdout — must not appear inside the file it announces
        console.log(`${formatTime()} info: Debug log: "${path.resolve(logger.logPath)}"`);
    }

    // ── export ──────────────────────────────────────────────────────────────
    if (sub === 'export') {
        if (hasTo) {
            log.error('--to is not valid for export. Did you mean import?');
            return 1;
        }

        const des = [values.de ?? []].flat();
        if (des.length === 0) {
            log.error('export requires at least one --de <customerKey>');
            return 1;
        }

        if (hasFrom && hasPositional) {
            log.error(
                'Cannot mix a positional <credential>/<bu> with --from. Use one or the other.',
            );
            return 1;
        }

        if (!hasFrom && !hasPositional) {
            log.error(
                'export requires either a positional <credential>/<bu> or at least one --from <cred>/<bu>.',
            );
            printHelp();
            return 1;
        }

        if (hasFrom) {
            let sources;
            try {
                sources = fromFlags.map(parseCredBu);
            } catch (ex) {
                log.error(ex.message);
                return 1;
            }
            const { mcdevrc, mcdevAuth } = loadProjectConfig(projectRoot);
            let maxRowsPerFile;
            try {
                maxRowsPerFile = parseOptionalPositiveInt(values['max-rows-per-file']);
            } catch (ex) {
                log.error(ex.message);
                return 1;
            }
            await multiBuExport({
                projectRoot,
                mcdevrc,
                mcdevAuth,
                sources,
                deKeys: des,
                format: /** @type {'csv'|'tsv'|'json'} */ (fmt),
                jsonPretty: values['json-pretty'],
                useGit: isUseGit,
                maxRowsPerFile,
                logger,
            });
            return 0;
        }

        let maxRowsPerFile;
        try {
            maxRowsPerFile = parseOptionalPositiveInt(values['max-rows-per-file']);
        } catch (ex) {
            log.error(ex.message);
            return 1;
        }

        const { credential, bu } = parseCredBu(credBuRaw);
        const { mcdevrc, mcdevAuth } = loadProjectConfig(projectRoot);
        const { mid, authCred } = resolveCredentialAndMid(mcdevrc, mcdevAuth, credential, bu);
        const sdk = new SDK(buildSdkAuthObject(authCred, mid), buildSdkOptions(logger));
        for (const deKey of des) {
            const { paths: outPaths, rowCount } = await exportDataExtensionToFile(sdk, {
                projectRoot,
                credentialName: credential,
                buName: bu,
                deKey,
                format: /** @type {'csv'|'tsv'|'json'} */ (fmt),
                jsonPretty: values['json-pretty'],
                useGit: isUseGit,
                maxRowsPerFile,
            });
            const label = outPaths.map((p) => `"${path.resolve(p)}"`).join(', ');
            log.info(`Exported: ${label} (${rowCount} rows)`);
        }
        return 0;
    }

    // ── import ──────────────────────────────────────────────────────────────
    if (sub === 'import') {
        const mode = values.mode ?? 'upsert';
        if (!['upsert', 'insert'].includes(mode)) {
            log.error(`Invalid --mode: ${mode} (use upsert or insert)`);
            return 1;
        }

        if (values['skip-empty-lines'] && values['no-skip-empty-lines']) {
            log.error('Conflicting flags: --skip-empty-lines and --no-skip-empty-lines.');
            return 1;
        }
        const isSkipEmptyLines = !values['no-skip-empty-lines'];
        const clear = values['clear-before-import'];
        const acceptRisk = values['i-accept-clear-data-risk'];

        // ── File-to-multi-BU import: --to + --file (no --from) ─────────────
        if (hasTo && !hasFrom && values.file?.length > 0) {
            if (hasPositional) {
                log.error(
                    'Cannot mix a positional <credential>/<bu> with --to/--file. Use one or the other.',
                );
                return 1;
            }
            if (values.de?.length > 0) {
                log.error('Cannot mix --de with --file in multi-target import. Use --file only.');
                return 1;
            }
            const filePaths = values.file;
            let targets;
            try {
                targets = toFlags.map(parseCredBu);
            } catch (ex) {
                log.error(ex.message);
                return 1;
            }
            const { mcdevrc, mcdevAuth } = loadProjectConfig(projectRoot);
            const crossBuHadError = await crossBuImport({
                projectRoot,
                mcdevrc,
                mcdevAuth,
                filePaths,
                targets,
                format: /** @type {'csv'|'tsv'|'json'} */ (fmt),
                mode: /** @type {'upsert'|'insert'} */ (mode),
                backupBeforeImport,
                skipEmptyLines: isSkipEmptyLines,
                clearBeforeImport: clear,
                acceptRiskFlag: acceptRisk,
                isTTY: process.stdin.isTTY === true,
                useGit: isUseGit,
                logger,
            });
            return crossBuHadError ? 1 : 0;
        }

        // ── Cross-BU import (API mode): --from + --to + --de ────────────────
        if (hasFrom || hasTo) {
            if (hasPositional) {
                log.error(
                    'Cannot mix a positional <credential>/<bu> with --from/--to. Use one or the other.',
                );
                return 1;
            }
            if (!hasFrom) {
                log.error('--to requires --from <cred>/<bu> to specify the source Business Unit.');
                return 1;
            }
            if (!hasTo) {
                log.error(
                    '--from requires at least one --to <cred>/<bu> to specify target Business Unit(s).',
                );
                return 1;
            }
            if (fromFlags.length > 1) {
                log.error(
                    'import accepts exactly one --from <cred>/<bu> (use multiple --to for multiple targets).',
                );
                return 1;
            }
            if (values.file?.length > 0) {
                log.error(
                    '--file cannot be combined with --from/--to/--de. For file-based multi-target import use --to + --file (without --from).',
                );
                return 1;
            }
            const deKeys = [values.de ?? []].flat();
            if (deKeys.length === 0) {
                log.error('Cross-BU import requires at least one --de <customerKey>.');
                return 1;
            }
            let sourceParsed;
            let targets;
            try {
                sourceParsed = parseCredBu(fromFlags[0]);
                targets = toFlags.map(parseCredBu);
            } catch (ex) {
                log.error(ex.message);
                return 1;
            }
            const { mcdevrc, mcdevAuth } = loadProjectConfig(projectRoot);
            const crossBuApiHadError = await crossBuImport({
                projectRoot,
                mcdevrc,
                mcdevAuth,
                sourceCred: sourceParsed.credential,
                sourceBu: sourceParsed.bu,
                targets,
                deKeys,
                format: /** @type {'csv'|'tsv'|'json'} */ (fmt),
                mode: /** @type {'upsert'|'insert'} */ (mode),
                backupBeforeImport,
                skipEmptyLines: isSkipEmptyLines,
                clearBeforeImport: clear,
                acceptRiskFlag: acceptRisk,
                isTTY: process.stdin.isTTY === true,
                useGit: isUseGit,
                logger,
            });
            return crossBuApiHadError ? 1 : 0;
        }

        // ── Single-BU import (original behavior) ────────────────────────────
        if (!hasPositional) {
            log.error(
                'import requires either a positional <credential>/<bu> or --from/--to flags.',
            );
            printHelp();
            return 1;
        }

        const hasDe = values.de?.length > 0;
        const hasFile = values.file?.length > 0;
        if (hasDe === hasFile) {
            log.error(
                'import requires exactly one of: repeated --de <key> OR repeated --file <path>',
            );
            return 1;
        }

        const { credential, bu } = parseCredBu(credBuRaw);
        const { mcdevrc, mcdevAuth } = loadProjectConfig(projectRoot);
        const { mid, authCred } = resolveCredentialAndMid(mcdevrc, mcdevAuth, credential, bu);
        const sdk = new SDK(buildSdkAuthObject(authCred, mid), buildSdkOptions(logger));

        if (hasDe) {
            const deKeys = [values.de ?? []].flat();
            const dataDirectory = dataDirectoryForBu(projectRoot, credential, bu);
            let preparedSets;
            try {
                const candidatesByKey = new Map();
                for (const deKey of deKeys) {
                    candidatesByKey.set(deKey, await findImportCandidates(dataDirectory, deKey));
                }
                preparedSets = await prepareImportSets(candidatesByKey, isSkipEmptyLines);
            } catch (ex) {
                log.error(ex.message);
                return 1;
            }
            if (backupBeforeImport === true) {
                const beforeOpen = await createBackupPathGuard(
                    preparedSets
                        .values()
                        .flatMap((prepared) => prepared.paths)
                        .toArray(),
                );
                for (const deKey of deKeys) {
                    const { paths: outPaths, rowCount } = await exportDataExtensionToFile(sdk, {
                        projectRoot,
                        credentialName: credential,
                        buName: bu,
                        deKey,
                        format: /** @type {'csv'|'tsv'|'json'} */ (fmt),
                        useGit: false,
                        beforeOpen,
                    });
                    const label = outPaths.map((p) => `"${path.resolve(p)}"`).join(', ');
                    log.info(`Backup export: ${label} (${rowCount} rows)`);
                }
            }
            if (clear) {
                await confirmClearBeforeImport({
                    deKeys,
                    acceptRiskFlag: acceptRisk,
                    isTTY: process.stdin.isTTY === true,
                });
            }
            let isAnyError = false;
            const priorSources = [];
            for (const deKey of deKeys) {
                const prepared = preparedSets.get(deKey);
                const {
                    paths: importPaths,
                    format: detectedFormat,
                    recordCount: rowCount,
                } = prepared;

                const countBefore = await getDeRowCount(sdk, deKey);
                log.info(
                    `Row count before import: ${countBefore ?? '(unavailable)'} (DE "${deKey}")`,
                );

                let isClearedSingleDe = false;
                let clearStatus = clear ? 'skipped (already empty)' : 'not requested';
                let submission;
                try {
                    if (clear) {
                        if (countBefore === 0) {
                            log.info(
                                `Skipping clear-data for DE "${deKey}" — DE is already empty.`,
                            );
                        } else {
                            clearStatus = 'attempted; outcome unknown';
                            await clearDataExtensionRows(sdk.soap, deKey);
                            clearStatus = 'succeeded';
                            isClearedSingleDe = true;
                            log.warn(`Cleared data: DE "${deKey}"`);
                        }
                    }
                    const totalMemoryBatches = Math.max(
                        1,
                        Math.ceil(rowCount / MAX_OBJECTS_PER_BATCH),
                    );
                    const rowSource = streamRowsFromImportPaths(
                        importPaths,
                        detectedFormat,
                        prepared,
                    );
                    submission = await importRowsStreamingForDe(sdk, {
                        deKey,
                        rowSource,
                        mode: /** @type {'upsert'|'insert'} */ (mode),
                        totalMemoryBatches,
                    });
                } catch (ex) {
                    throw importFailure(ex, deKey, clearStatus, priorSources);
                }
                const { count: n, requestIds } = submission;
                priorSources.push(deKey);
                const sourceLabel = importPaths.map((p) => `"${path.resolve(p)}"`).join(', ');
                log.info(`Imported: ${sourceLabel} (${n} rows) -> DE ${deKey}`);

                const importHadError = await pollAsyncImportCompletion(sdk, requestIds);
                if (importHadError) {
                    isAnyError = true;
                }

                const countAfter = await getDeRowCount(sdk, deKey);
                log.info(
                    `Row count after import: ${countAfter ?? '(unavailable)'} (DE "${deKey}")`,
                );
                warnIfImportCountUnexpected({
                    countBefore,
                    cleared: isClearedSingleDe,
                    countAfter,
                    imported: n,
                    mode: /** @type {'upsert'|'insert'} */ (mode),
                    label: `DE "${deKey}"`,
                });
            }
            return isAnyError ? 1 : 0;
        }

        const fileList = values.file ?? [];
        /**
         * @type {string[]}
         */
        const keysFromFiles = [];
        const pathsByDeKey = new Map();
        let preparedSets;
        try {
            for (const fp of fileList) {
                const { customerKey } = resolveExplicitImportBasename(path.basename(fp));
                if (!pathsByDeKey.has(customerKey)) {
                    keysFromFiles.push(customerKey);
                }
                const list = pathsByDeKey.get(customerKey) ?? [];
                list.push(fp);
                pathsByDeKey.set(customerKey, list);
            }
            preparedSets = await prepareImportSets(pathsByDeKey, isSkipEmptyLines, {
                explicitSelection: true,
            });
        } catch (ex) {
            log.error(ex.message);
            return 1;
        }
        if (backupBeforeImport === true) {
            const beforeOpen = await createBackupPathGuard(
                preparedSets
                    .values()
                    .flatMap((prepared) => prepared.paths)
                    .toArray(),
            );
            for (const deKey of keysFromFiles) {
                const { paths: outPaths, rowCount } = await exportDataExtensionToFile(sdk, {
                    projectRoot,
                    credentialName: credential,
                    buName: bu,
                    deKey,
                    format: /** @type {'csv'|'tsv'|'json'} */ (fmt),
                    useGit: false,
                    beforeOpen,
                });
                const label = outPaths.map((p) => `"${path.resolve(p)}"`).join(', ');
                log.info(`Backup export: ${label} (${rowCount} rows)`);
            }
        }
        if (clear) {
            await confirmClearBeforeImport({
                deKeys: keysFromFiles,
                acceptRiskFlag: acceptRisk,
                isTTY: process.stdin.isTTY === true,
            });
        }
        let isAnyFileError = false;
        const priorSources = [];
        for (const customerKey of keysFromFiles) {
            const prepared = preparedSets.get(customerKey);
            const { paths: importPaths, format: detectedFormat, recordCount: rowCount } = prepared;

            const countBefore = await getDeRowCount(sdk, customerKey);
            log.info(
                `Row count before import: ${countBefore ?? '(unavailable)'} (DE "${customerKey}")`,
            );

            let isClearedMultiFileDe = false;
            let clearStatus = clear ? 'skipped (already empty)' : 'not requested';
            let submission;
            try {
                if (clear) {
                    if (countBefore === 0) {
                        log.info(
                            `Skipping clear-data for DE "${customerKey}" — DE is already empty.`,
                        );
                    } else {
                        clearStatus = 'attempted; outcome unknown';
                        await clearDataExtensionRows(sdk.soap, customerKey);
                        clearStatus = 'succeeded';
                        isClearedMultiFileDe = true;
                        log.warn(`Cleared data: DE "${customerKey}"`);
                    }
                }
                const totalMemoryBatches = Math.max(1, Math.ceil(rowCount / MAX_OBJECTS_PER_BATCH));
                const rowSource = streamRowsFromImportPaths(importPaths, detectedFormat, prepared);
                submission = await importRowsStreamingForDe(sdk, {
                    deKey: customerKey,
                    rowSource,
                    mode: /** @type {'upsert'|'insert'} */ (mode),
                    totalMemoryBatches,
                });
            } catch (ex) {
                throw importFailure(ex, customerKey, clearStatus, priorSources);
            }
            const { count: n, requestIds } = submission;
            priorSources.push(customerKey);
            const sourceLabel = importPaths.map((p) => `"${path.resolve(p)}"`).join(', ');
            log.info(`Imported: ${sourceLabel} (${n} rows)`);

            const importHadError = await pollAsyncImportCompletion(sdk, requestIds);
            if (importHadError) {
                isAnyFileError = true;
            }

            const countAfter = await getDeRowCount(sdk, customerKey);
            log.info(
                `Row count after import: ${countAfter ?? '(unavailable)'} (DE "${customerKey}")`,
            );
            warnIfImportCountUnexpected({
                countBefore,
                cleared: isClearedMultiFileDe,
                countAfter,
                imported: n,
                mode: /** @type {'upsert'|'insert'} */ (mode),
                label: `DE "${customerKey}"`,
            });
        }
        return isAnyFileError ? 1 : 0;
    }

    log.error(`Unknown command: ${sub}`);
    printHelp();
    return 1;
}
