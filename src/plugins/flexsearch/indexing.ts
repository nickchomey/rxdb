/**
 * FlexSearch index operations.
 * Handles index creation, document indexing from storage change pages,
 * and checkpoint catch-up. Synchronization after writes happens by
 * catching up from the last checkpoint over bulkWrite results (see
 * index.ts), not via a change-stream subscription.
 */

import { Document as FlexSearchDocument, type FieldOptions } from 'flexsearch';
import { getChangedDocumentsSince } from '../../rx-storage-helper.ts';
import { promiseWait } from '../utils/index.ts';
import type {
    RxDocumentData,
    RxStorageDefaultCheckpoint,
    RxStorageInstance
} from '../../types/index.d.ts';
import type {
    FlexSearchFieldConfig,
    FlexSearchIndexedDocument,
    FlexSearchRuntimeState,
    FlexSearchTransformContext
} from './types.ts';

const CATCHUP_BATCH_SIZE = 200;

/**
 * Creates a FlexSearch Document index with the given field configurations.
 */
export function createFlexSearchIndex(
    primaryPath: string,
    fields: Array<{ field: string; config: FlexSearchFieldConfig }>,
    defaultOptions: Partial<FlexSearchFieldConfig> = {},
    tagFields: string[] = []
): FlexSearchRuntimeState['index'] {
    const descriptors: Array<FieldOptions<FlexSearchIndexedDocument, false, false>> = fields.map(row => ({
        field: row.field,
        ...defaultOptions,
        ...row.config
    }) as FieldOptions<FlexSearchIndexedDocument, false, false>);

    return new FlexSearchDocument<FlexSearchIndexedDocument>({
        id: primaryPath,
        index: descriptors,
        ...(tagFields.length > 0 ? { tag: tagFields } : {}),
        store: false
    });
}

/**
 * Builds the transform context for one catch-up batch, when configured.
 * A resolved object carrying `degraded: true` marks the batch degraded
 * on the state (see FlexSearchCreateTransformContext).
 */
async function transformContextFor(
    state: FlexSearchRuntimeState
): Promise<FlexSearchTransformContext> {
    const contextValue = state.createTransformContext
        ? await state.createTransformContext(state.databaseName, state.collectionName)
        : undefined;
    state.contextDegraded = Boolean(
        contextValue &&
        typeof contextValue === 'object' &&
        (contextValue as { degraded?: unknown }).degraded === true
    );
    return {
        databaseName: state.databaseName,
        collectionName: state.collectionName,
        context: contextValue
    };
}

/**
 * Shapes one stored document for the index at an indexing call site:
 * deleted documents and transform-null results return null (remove);
 * without a transform the raw stored document is indexed as before.
 */
async function indexedDocumentFor(
    state: FlexSearchRuntimeState,
    documentData: Record<string, unknown>,
    context: FlexSearchTransformContext,
    primaryValue: string
): Promise<FlexSearchIndexedDocument | null> {
    if (documentData._deleted === true) {
        return null;
    }
    const transform = state.docToIndexedDocument;
    if (!transform) {
        return documentData as unknown as FlexSearchIndexedDocument;
    }
    const indexed = await transform(documentData, context);
    if (indexed !== null && !(state.primaryPath in indexed)) {
        indexed[state.primaryPath] = primaryValue;
    }
    return indexed;
}

/** Applies one raw document to the index through the transform, if any. */
async function applyDocument(
    state: FlexSearchRuntimeState,
    documentData: Record<string, unknown>,
    context: FlexSearchTransformContext
): Promise<void> {
    const primaryValue = getPrimaryValue(documentData as RxDocumentData<unknown>, state.primaryPath);
    if (!primaryValue) {
        return;
    }
    const indexed = await indexedDocumentFor(state, documentData, context, primaryValue);
    if (indexed === null) {
        state.index.remove(primaryValue);
    } else {
        state.index.add(indexed);
    }
}

/**
 * Re-indexes one raw stored document through the collection transform
 * (the fan-out entry point behind enqueueReindex): a deleted document
 * or a null transform result leaves the index. A prepared context
 * (built by the fan-out for a whole batch) may be supplied.
 */
export async function reindexDocument(
    state: FlexSearchRuntimeState,
    documentData: Record<string, unknown>,
    preparedContext?: FlexSearchTransformContext
): Promise<void> {
    const context = preparedContext ?? await transformContextFor(state);
    await applyDocument(state, documentData, context);
}

/**
 * Catches up the index from a checkpoint by applying all changes since that point.
 * The document transform (when configured) is applied here — the
 * checkpoint catch-up call site shared by the initial build and write
 * catch-ups — and by reindexDocument, the fan-out call site. After the
 * checkpoint advances, the wrapper `onWrite` fan-out (when configured)
 * receives every raw document applied, deletes included.
 * Returns true if any changes were applied.
 */
export async function catchUpFromCheckpoint<RxDocType, Internals, InstanceCreationOptions>(
    state: FlexSearchRuntimeState,
    instance: RxStorageInstance<RxDocType, Internals, InstanceCreationOptions, RxStorageDefaultCheckpoint>,
    startCheckpoint?: RxStorageDefaultCheckpoint
): Promise<boolean> {
    let checkpoint = startCheckpoint;
    // Retained only for the onWrite fan-out payload; without onWrite a
    // large initial build must not accumulate every applied document.
    const applied: Array<Record<string, unknown>> = [];
    let hasChanges = false;

    while (true) {
        const changed = await getChangedDocumentsSince(
            instance,
            CATCHUP_BATCH_SIZE,
            checkpoint
        );
        if (changed.documents.length > 0) {
            if (!state.docToIndexedDocument) {
                // Fast path, unchanged from before transforms existed:
                // indexing stays synchronous per batch, so a query
                // issued during init observes the same completion
                // timing it always did.
                hasChanges = true;
                changed.documents.forEach(documentData => {
                    if (state.onWrite) {
                        applied.push(documentData as unknown as Record<string, unknown>);
                    }
                    const primaryValue = getPrimaryValue(documentData, state.primaryPath);
                    if (!primaryValue) {
                        return;
                    }
                    if (documentData._deleted) {
                        state.index.remove(primaryValue);
                    } else {
                        state.index.add(documentData as unknown as FlexSearchIndexedDocument);
                    }
                });
            } else {
                // Build the context per batch, after the changed documents
                // are read: a context built when the catch-up started can
                // predate the writes this catch-up then applies, indexing
                // them without the data those writes themselves introduced.
                hasChanges = true;
                const context = await transformContextFor(state);
                for (const documentData of changed.documents) {
                    const raw = documentData as unknown as Record<string, unknown>;
                    if (state.onWrite) {
                        applied.push(raw);
                    }
                    await applyDocument(state, raw, context);
                }
            }
        }

        const previousCheckpoint = checkpoint;
        checkpoint = changed.checkpoint;

        // Safety guard against broken storage implementations that return full batches
        // but never advance checkpoints, which would otherwise loop forever.
        const checkpointUnchanged = Boolean(
            checkpoint &&
            previousCheckpoint &&
            checkpoint.id === previousCheckpoint.id &&
            checkpoint.lwt === previousCheckpoint.lwt
        );
        if (
            changed.documents.length >= CATCHUP_BATCH_SIZE &&
            (
                (!checkpoint && !previousCheckpoint) ||
                checkpointUnchanged
            )
        ) {
            break;
        }

        if (changed.documents.length < CATCHUP_BATCH_SIZE) {
            break;
        }
        // Yield to prevent blocking
        await promiseWait(0);
    }

    if (checkpoint) {
        state.checkpoint = {
            id: checkpoint.id,
            lwt: checkpoint.lwt
        };
    }

    if (hasChanges && state.onWrite) {
        await state.onWrite({
            databaseName: state.databaseName,
            collectionName: state.collectionName,
            documents: applied
        });
    }

    return hasChanges;
}

// -------------------------------


/**
 * Extracts the primary key value from a document.
 * Returns undefined if the primary value is not a string or number.
 */
function getPrimaryValue<RxDocType>(
    documentData: RxDocumentData<RxDocType>,
    primaryPath: string
): string | undefined {
    const primaryValue = (documentData as Record<string, unknown>)[primaryPath];
    if (typeof primaryValue === 'string') {
        return primaryValue;
    }
    if (typeof primaryValue === 'number') {
        return String(primaryValue);
    }
    return undefined;
}