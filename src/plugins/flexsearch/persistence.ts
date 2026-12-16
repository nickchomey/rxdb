/**
 * FlexSearch persistence layer.
 * Handles snapshot export/import, restoration, debounced persistence,
 * and metadata storage.
 *
 * Snapshots are data-only bulk JSON: exportDocumentBulk(false) yields a
 * JSON string of [key, data] entries, stored inside a versioned wrapper
 * (see FlexSearchSnapshotWrapper). Restore imports that payload into a
 * scratch index and swaps it in only on full success, so a corrupt or
 * partial payload can never leave a half-injected index behind. No
 * stored code is ever executed, so no unsafe-eval CSP allowance is
 * needed.
 */

import {
    createRevision,
    flatClone,
    getDefaultRevision,
    getDefaultRxDocumentMeta,
    now
} from '../utils/index.ts';
import type { RxStorageDefaultCheckpoint } from '../../types/index.d.ts';
import type {
    FlexSearchMetaDocument,
    FlexSearchMetaDocumentData,
    FlexSearchPersistenceConfig,
    FlexSearchRuntimeState,
    FlexSearchSnapshotWrapper
} from './types.ts';
import { FLEXSEARCH_LIB_VERSION, FLEXSEARCH_META_VERSION } from './types.ts';
import { catchUpFromCheckpoint, createFlexSearchIndex } from './indexing.ts';


function logDebug(state: FlexSearchRuntimeState, message: string): void {
    if (!state.debug) {
        return;
    }
    console.log(`[FlexSearch Example][${state.collectionName}] ${message}`);
}

type FlexIndex = FlexSearchRuntimeState['index'];

/**
 * Exports an index as bulk JSON via exportDocumentBulk(false).
 * The sibling flexsearch dist predates the bulk methods (it exposes
 * the entry-level export()/import(key, data) pair but not
 * exportDocumentBulk), so when the bulk method is absent we collect
 * the same [key, data] entries via export() and stringify them —
 * byte-identical payload format to exportDocumentBulk(false).
 * Delete this fallback once the rebuilt dist lands.
 */
async function exportIndexBulkPayload(index: FlexIndex): Promise<string> {
    if (typeof index.exportDocumentBulk === 'function') {
        const result = await index.exportDocumentBulk(false);
        return typeof result === 'string'
            ? result
            : new TextDecoder().decode(result);
    }
    const entries = new Map<string, unknown>();
    index.export((key, data) => {
        entries.set(key, data);
    });
    return JSON.stringify([...entries]);
}

/**
 * Imports a bulk-JSON payload produced by exportIndexBulkPayload.
 * Uses importDocumentBulk when available; otherwise applies the same
 * entries one by one via the entry-level import(key, data) API.
 */
async function importIndexBulkPayload(index: FlexIndex, payload: string): Promise<void> {
    if (typeof index.importDocumentBulk === 'function') {
        await index.importDocumentBulk(payload, false);
        return;
    }
    const entries = JSON.parse(payload) as Array<[string, string]>;
    if (!Array.isArray(entries)) {
        throw new Error('FlexSearch snapshot payload is not an entry array');
    }
    entries.forEach(([key, data]) => {
        index.import(key, data);
    });
}

/**
 * Parses and validates a stored snapshot wrapper string. Returns
 * undefined for anything that is not a well-formed wrapper for the
 * current meta version and schema fingerprint.
 */
function parseSnapshotWrapper(
    state: FlexSearchRuntimeState,
    serialized: string
): FlexSearchSnapshotWrapper | undefined {
    let parsed: unknown;
    try {
        parsed = JSON.parse(serialized);
    } catch {
        return undefined;
    }
    if (!parsed || typeof parsed !== 'object') {
        return undefined;
    }
    const wrapper = parsed as Partial<FlexSearchSnapshotWrapper>;
    if (
        wrapper.version !== FLEXSEARCH_META_VERSION ||
        wrapper.schemaHash !== state.schemaHash ||
        typeof wrapper.payload !== 'string' ||
        wrapper.payload.length === 0
    ) {
        return undefined;
    }
    return wrapper as FlexSearchSnapshotWrapper;
}


/**
 * Initializes the FlexSearch index state on storage instance creation.
 * Attempts to restore from serialized snapshot, falls back to rebuild if invalid.
 * Catches up any changes since the last checkpoint.
 */
export async function initializeIndexState<RxDocType, Internals, InstanceCreationOptions>(
    state: FlexSearchRuntimeState,
    instance: any,
    databaseInstanceToken: string
): Promise<void> {
    const initStartedAt = now();
    const metaDocument = await readMetaDocument(state);

    const wrapper = (
        metaDocument &&
        metaDocument.version === FLEXSEARCH_META_VERSION &&
        metaDocument.schemaHash === state.schemaHash &&
        typeof metaDocument.serialized === 'string' &&
        metaDocument.serialized.length > 0
    )
        ? parseSnapshotWrapper(state, metaDocument.serialized)
        : undefined;

    let startCheckpoint: RxStorageDefaultCheckpoint | undefined;
    let restoredFromSnapshot = false;
    if (wrapper && metaDocument) {
        try {
            const restoreStartedAt = now();
            logDebug(
                state,
                `Restoring persisted snapshot (${wrapper.payload.length.toLocaleString()} bytes) from metadata storage`
            );

            // Import into a scratch index first: only a fully successful
            // import is swapped in, so a payload that fails part-way can
            // never leave state.index half-injected.
            const scratchIndex = createFlexSearchIndex(
                state.primaryPath,
                state.fieldConfigs ?? state.indexedFields.map(field => ({ field, config: {} })),
                state.defaultIndexOptions ?? {},
                state.tagFields ?? []
            );
            await importIndexBulkPayload(scratchIndex, wrapper.payload);
            state.index = scratchIndex;
            restoredFromSnapshot = true;
            logDebug(
                state,
                `Snapshot restored and swapped in in ${(now() - restoreStartedAt).toFixed(2)}ms`
            );
        } catch (error) {
            // Snapshot is optional; if restore fails we rebuild by catch-up/indexing path below.
            restoredFromSnapshot = false;
            logDebug(state, `Snapshot restore failed, rebuilding index from storage changes`);
        }

        if (restoredFromSnapshot) {
            if (wrapper.checkpoint && typeof wrapper.checkpoint.id === 'string' && typeof wrapper.checkpoint.lwt === 'number') {
                startCheckpoint = wrapper.checkpoint;
            } else if (metaDocument.checkpointId && typeof metaDocument.checkpointLwt === 'number') {
                startCheckpoint = {
                    id: metaDocument.checkpointId,
                    lwt: metaDocument.checkpointLwt
                };
            }
            if (startCheckpoint) {
                state.checkpoint = startCheckpoint;
            }
        }
    }

    // If we restored from snapshot, only catch up changes AFTER the snapshot checkpoint.
    // This prevents rebuilding the entire index and interfering with the restored state.
    const caughtUpChanges = await catchUpFromCheckpoint(
        state,
        instance,
        restoredFromSnapshot ? startCheckpoint : undefined
    );

    if (restoredFromSnapshot) {
        logDebug(
            state,
            `Snapshot injection complete after catch-up in ${(now() - initStartedAt).toFixed(2)}ms` +
            (caughtUpChanges ? ' (applied post-snapshot changes)' : ' (no post-snapshot changes)')
        );
    }

    // Persisting at init is part of honoring the persistence config:
    // without meta storage (persistence omitted) the wrapper stays
    // purely in-memory and must not serialize or write a snapshot.
    // Initialization itself runs as one unit on the write queue
    // (state.ready, see index.ts), so this persist is serialized
    // against timer persists and write catch-ups, which enqueue
    // behind it — it must not bypass the queue with a parallel write.
    if (state.metaStorage && (!restoredFromSnapshot || caughtUpChanges)) {
        await persistIndexSnapshot(
            state,
            databaseInstanceToken,
            restoredFromSnapshot ? 'catch-up re-persist' : 'initial build persist'
        );
    }
}


/**
 * Schedules debounced persistence after write operations.
 * Uses adaptive timing based on actual serialization duration.
 */
export function schedulePersistence(
    state: FlexSearchRuntimeState,
    persistence: FlexSearchPersistenceConfig,
    databaseInstanceToken: string
): void {
    if (!state.metaStorage) {
        return;
    }

    const config = {
        minDebounce: persistence?.minDebounce ?? 1000,
        maxDebounce: persistence?.maxDebounce ?? 10000,
        adaptive: persistence?.adaptive ?? true
    };
    const currentTime = now();
    if (!state.firstChangeAt) {
        state.firstChangeAt = currentTime;
    }

    const activeDebounce = state.dynamicDebounceMs ?? config.minDebounce;
    const elapsed = currentTime - state.firstChangeAt;
    const remainingMax = config.maxDebounce - elapsed;
    const delay = remainingMax <= 0 ? 0 : Math.min(activeDebounce, remainingMax);

    if (state.persistenceTimer) {
        clearTimeout(state.persistenceTimer);
    }
    state.persistenceTimer = setTimeout(() => {
        const startedAt = now();
        void enqueueStateWork(state, async () => {
            await persistIndexSnapshot(state, databaseInstanceToken);
            if (config.adaptive) {
                const workDuration = Math.max(5, now() - startedAt);
                state.dynamicDebounceMs = Math.max(
                    config.minDebounce,
                    Math.min(config.maxDebounce, workDuration * 8)
                );
            }
        });
    }, delay);
}


/**
 * Enqueues async work to prevent concurrent operations.
 * All write queue operations run serially.
 */
export function enqueueStateWork(
    state: FlexSearchRuntimeState,
    work: () => Promise<void>
): Promise<void> {
    const current = state.writeQueue ?? Promise.resolve();
    const next = current.then(work).catch(error => {
        // Mark the state failed (sticky: never cleared by later success,
        // so an adapter gate can fall back instead of serving a stale
        // index) but keep the queue serving. Scope of recovery: a unit
        // that fails while indexing leaves the checkpoint unadvanced,
        // so the next catch-up re-applies every change since it. A unit
        // that fails inside the onWrite fan-out is NOT re-applied that
        // way: catch-up advances the checkpoint before the fan-out
        // runs, so those referrer reindexes are simply lost until a
        // later write re-triggers them.
        state.failed = true;
        console.error('[FlexSearch] queued work failed', error);
    });
    state.writeQueue = next;
    return next;
}

/**
 * Reads the FlexSearch metadata document from storage.
 */
async function readMetaDocument(
    state: FlexSearchRuntimeState
): Promise<FlexSearchMetaDocumentData | undefined> {
    if (!state.metaStorage) {
        return undefined;
    }
    try {
        const docs = await state.metaStorage.findDocumentsById([state.metaDocumentId], false);
        const doc = docs[0] as FlexSearchMetaDocumentData | undefined;
        if (!doc || doc._deleted) {
            return undefined;
        }
        return doc;
    } catch (error) {
        // A failed meta read must not reject initialization: the caller
        // treats an undefined meta document as "no snapshot" and rebuilds
        // the index from storage instead.
        logDebug(state, 'Reading meta document failed, falling back to full rebuild');
        return undefined;
    }
}

/**
 * Writes a FlexSearch metadata document to storage.
 * Handles revision generation and conflict resolution.
 */
async function writeMetaDocument(
    state: FlexSearchRuntimeState,
    databaseInstanceToken: string,
    patch: Partial<FlexSearchMetaDocument>
): Promise<void> {
    if (!state.metaStorage) {
        return;
    }

    // Read-modify-write with ONE conflict retry: if another writer
    // updated the meta document between our read and write (storage
    // reports a 409 write error), re-read the current revision,
    // re-stamp, and rewrite the same patch once before giving up.
    for (let attempt = 0; attempt < 2; attempt++) {
        const previous = await readMetaDocument(state);
        const nextDocument: FlexSearchMetaDocumentData = previous ? flatClone(previous) : {
            id: state.metaDocumentId,
            version: FLEXSEARCH_META_VERSION,
            timestamp: now(),
            schemaHash: state.schemaHash,
            _attachments: {},
            _deleted: false,
            _meta: getDefaultRxDocumentMeta(),
            _rev: getDefaultRevision()
        };

        Object.assign(nextDocument, patch);
        nextDocument.id = state.metaDocumentId;
        nextDocument.version = FLEXSEARCH_META_VERSION;
        nextDocument.timestamp = now();
        nextDocument.schemaHash = state.schemaHash;
        nextDocument._deleted = false;
        nextDocument._meta.lwt = now();
        nextDocument._rev = createRevision(databaseInstanceToken, previous);

        const writeResult = await state.metaStorage.bulkWrite([
            {
                previous,
                document: nextDocument
            }
        ], 'flexsearch-meta-write');
        if (writeResult.error.length === 0) {
            return;
        }
        const writeError = writeResult.error[0] as { status?: number };
        if (writeError.status !== 409 || attempt === 1) {
            throw writeResult.error[0];
        }
    }
}

/**
 * Flushes a pending snapshot synchronously through the write queue:
 * clears the debounce timer and persists the current index before
 * returning. Called from the storage instance's close() so the tail
 * of writes since the last debounced persist is not lost. A no-op
 * when persistence is not configured (no meta storage).
 */
export async function flushPersistence(state: FlexSearchRuntimeState): Promise<void> {
    if (!state.metaStorage) {
        return;
    }
    if (state.persistenceTimer) {
        clearTimeout(state.persistenceTimer);
        state.persistenceTimer = undefined;
    }
    await enqueueStateWork(state, async () => {
        await persistIndexSnapshot(state, state.databaseInstanceToken, 'flush persist');
    });
}

/**
 * Persists the current index snapshot to metadata storage.
 * Updates checkpoint and resets persistence counters.
 */
export async function persistIndexSnapshot(
    state: FlexSearchRuntimeState,
    databaseInstanceToken: string,
    reason = 'persist'
): Promise<void> {
    const serializeStartedAt = now();
    const payload = await exportIndexBulkPayload(state.index);
    const serializeDuration = now() - serializeStartedAt;

    const wrapper: FlexSearchSnapshotWrapper = {
        version: FLEXSEARCH_META_VERSION,
        schemaHash: state.schemaHash,
        flexsearchVersion: FLEXSEARCH_LIB_VERSION,
        checkpoint: state.checkpoint
            ? { id: state.checkpoint.id, lwt: state.checkpoint.lwt }
            : undefined,
        payload
    };
    const serialized = JSON.stringify(wrapper);

    const persistStartedAt = now();

    await writeMetaDocument(state, databaseInstanceToken, {
        serialized,
        checkpointId: state.checkpoint?.id,
        checkpointLwt: state.checkpoint?.lwt
    });
    const persistDuration = now() - persistStartedAt;

    logDebug(
        state,
        `${reason}: serialized ${serialized.length.toLocaleString()} bytes in ${serializeDuration.toFixed(2)}ms and persisted in ${persistDuration.toFixed(2)}ms`
    );
    state.changesSinceLastPersist = 0;
    state.firstChangeAt = undefined;
}
