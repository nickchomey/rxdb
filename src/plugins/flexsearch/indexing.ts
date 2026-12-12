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
    FlexSearchRuntimeState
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
 * Catches up the index from a checkpoint by applying all changes since that point.
 * Returns true if any changes were applied.
 */
export async function catchUpFromCheckpoint<RxDocType, Internals, InstanceCreationOptions>(
    state: FlexSearchRuntimeState,
    instance: RxStorageInstance<RxDocType, Internals, InstanceCreationOptions, RxStorageDefaultCheckpoint>,
    startCheckpoint?: RxStorageDefaultCheckpoint
): Promise<boolean> {
    let checkpoint = startCheckpoint;
    let hasChanges = false;

    while (true) {
        const changed = await getChangedDocumentsSince(
            instance,
            CATCHUP_BATCH_SIZE,
            checkpoint
        );
        if (changed.documents.length > 0) {
            hasChanges = true;
            changed.documents.forEach(documentData => {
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