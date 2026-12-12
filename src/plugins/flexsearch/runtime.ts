/**
 * FlexSearch runtime state management.
 * Handles lifecycle, state storage, and cleanup for per-collection indexes.
 *
 * Runtime state is stored in-memory keyed by "{databaseName}::{collectionName}".
 * Each FTS-enabled collection gets one FlexSearchRuntimeState instance.
 */

import type { FlexSearchRuntimeState } from './types.ts';

/**
 * Global in-memory storage for FlexSearch runtime states.
 * One entry per FTS-enabled collection.
 */
const RUNTIME_STATES = new Map<string, FlexSearchRuntimeState>();

/**
 * Retrieves the FlexSearch runtime state for a collection.
 * Returns undefined if the collection doesn't have FTS enabled.
 */
export function getFlexSearchState(
    databaseName: string,
    collectionName: string
): FlexSearchRuntimeState | undefined {
    return RUNTIME_STATES.get(getRuntimeStateKey(databaseName, collectionName));
}

/**
 * Stores a FlexSearch runtime state for a collection.
 */
export function setFlexSearchState(
    databaseName: string,
    collectionName: string,
    state: FlexSearchRuntimeState
): void {
    RUNTIME_STATES.set(getRuntimeStateKey(databaseName, collectionName), state);
}

/**
 * Removes and cleans up FlexSearch runtime state.
 * Clears the persistence timer, drains the write queue, and closes
 * the meta storage. Callers that must persist the tail first (the
 * instance close hook) flush via flushPersistence before this runs.
 */
export async function removeFlexSearchState(
    databaseName: string,
    collectionName: string
): Promise<void> {
    const stateKey = getRuntimeStateKey(databaseName, collectionName);
    const state = RUNTIME_STATES.get(stateKey);
    if (!state) {
        return;
    }

    // Clear persistence timer
    if (state.persistenceTimer) {
        clearTimeout(state.persistenceTimer);
    }

    // Wait for any pending work
    if (state.writeQueue) {
        try {
            await state.writeQueue;
        } catch {
            // Ignore errors during cleanup
        }
    }

    // Close meta storage
    if (state.metaStorage) {
        try {
            await state.metaStorage.close();
        } catch {
            // Ignore errors during cleanup
        }
    }

    RUNTIME_STATES.delete(stateKey);
}

/**
 * Waits until the collection's retained `ready` promise and every
 * queued write-queue unit (catch-ups, fan-out reindexes) have settled.
 * This is the adapter-facing idle barrier: search-after-write awaits
 * it instead of reaching into the state. No-op without FTS state.
 * Loops because settling one unit can enqueue the next (fan-out).
 */
export async function awaitFlexSearchIdle(
    databaseName: string,
    collectionName: string
): Promise<void> {
    const state = getFlexSearchState(databaseName, collectionName);
    if (!state) {
        return;
    }
    let queued: Promise<void> | undefined;
    do {
        await state.ready;
        queued = state.writeQueue;
        if (queued) {
            await queued;
        }
    } while (state.writeQueue !== queued);
}

/**
 * Generates the runtime state key for a collection.
 * Format: "{databaseName}::{collectionName}"
 */
function getRuntimeStateKey(databaseName: string, collectionName: string): string {
    return `${databaseName}::${collectionName}`;
}