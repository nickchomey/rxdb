/**
 * RxDB FlexSearch Plugin
 *
 * Full-text search integration using FlexSearch as a storage wrapper.
 * Indexes collections named in the wrapper `collections` config, or
 * (deprecated fallback) collections with `fts` config on schema fields.
 * An optional `docToIndexedDocument` transform shapes indexed documents
 * at both indexing call sites (checkpoint catch-up and fan-out
 * reindexing via enqueueReindex); see types.ts.
 *
 * Architecture:
 * - Storage wrapper intercepts createStorageInstance()
 * - Per-collection FlexSearch indexes stored in runtime state
 * - After each successful bulkWrite, catches up from the last
 *   checkpoint over storage change pages on the write queue
 *   (initialization runs on the same queue as state.ready)
 * - Persists data-only bulk-JSON snapshots (exportDocumentBulk)
 *   with their checkpoint in a meta collection; close() flushes
 *   the pending snapshot before state removal
 * - Query rewriting via prePrepareRxQuery/prePrepareQuery hooks
 *   ($fts -> primaryKey $in)
 *
 * Live-query limitation:
 * - The $fts rewrite runs at query creation time, so the candidate
 *   primary-key $in set is frozen for the lifetime of an RxQuery.
 * - A document inserted later that matches the search term is indexed
 *   (a fresh exec() finds it), but it never joins an already-created
 *   live subscription (query.$), because its id is not in the frozen
 *   candidate set the subscription re-checks on each change event.
 * - Callers that need live text results must create a new query after
 *   writes: only a new find()/fts() call re-runs the rewrite, while
 *   exec() on the same RxQuery reuses the frozen candidate set. A
 *   future fix that re-searches on each emission would supersede this
 *   limitation and the regression test pinning it in
 *   test/unit/flexsearch.test.ts.
 *
 * Modules:
 * - schema.ts: FTS config extraction/validation, schema keyword
 *   stripping, meta schema, snapshot fingerprint
 * - indexing.ts: Index creation and checkpoint catch-up
 * - persistence.ts: Bulk export/import, debounced persistence,
 *   meta-document read/write with one conflict retry
 * - runtime.ts: State management and lifecycle
 * - query-rewrite.ts: Query hooks and selector rewriting
 */

import { wrapRxStorageInstance } from '../../plugin-helpers.ts';
import type {
    RxPlugin,
    RxStorage,
    RxStorageInstanceCreationParams
} from '../../types/index.d.ts';
import type { RxPluginPrePrepareQueryArgs } from '../../types/rx-plugin.d.ts';
import type { FlexSearchReindexOptions, FlexSearchRuntimeState, FlexSearchSearchOptions, FlexSearchTransformContext, FlexSearchWrapperConfig } from './types.ts';

// Module imports
import { getPrimaryFieldOfPrimaryKey } from '../../rx-schema-helper.ts';
import { computeSchemaHash, extractFlexSearchConfig, getFlexSearchMetaSchema, stripFlexSearchSchemaKeywords, validateFtsFieldConfig } from './schema.ts';
import { createFlexSearchIndex, catchUpFromCheckpoint, reindexDocument } from './indexing.ts';
import { flushPersistence, initializeIndexState, schedulePersistence, enqueueStateWork } from './persistence.ts';
import { removeFlexSearchState, setFlexSearchState, getFlexSearchState } from './runtime.ts';
import { composePrimaryKeyInSelector, rewriteFtsQueryObject, rewriteFtsSelector, searchFlexIds } from './query-rewrite.ts';

// Constants
const FLEXSEARCH_META_COLLECTION_PREFIX = '_rxdb_flexsearch_meta_';
const FLEXSEARCH_META_DOC_ID = 'index-state';

/**
 * Type alias for wrapped storage instances.
 */
type WrappedStorageInstance<RxDocType, Internals, InstanceCreationOptions> = Awaited<
    ReturnType<RxStorage<Internals, InstanceCreationOptions>['createStorageInstance']>
>;

/**
 * Collection protocol extension for .fts() helper method.
 */
type FlexSearchCollectionPrototype = {
    fts?: (queryOrOptions?: string | FlexSearchSearchOptions, selector?: Record<string, unknown>) => unknown;
    find: (query: { selector: Record<string, unknown> }) => unknown;
    schema: {
        primaryPath: string;
    };
};

/**
 * Creates a FlexSearch storage wrapper.
 * Collections with `fts`-configured fields get automatic FTS indexing.
 * Non-FTS collections pass through unchanged.
 */
export function wrappedFlexSearchStorage<Internals, InstanceCreationOptions>(
    config: FlexSearchWrapperConfig
): RxStorage<Internals, InstanceCreationOptions> {
    const { storage, persistence, defaultIndexOptions, defaultSearchLimit, tagFields, debug, collections, docToIndexedDocument, createTransformContext, onWrite } = config;
    const wrappedStorageName = storage.name.startsWith('validate-')
        ? storage.name.replace('validate-', 'validate-flexsearch-')
        : `flexsearch-${storage.name}`;

    return Object.assign({}, storage, {
        name: wrappedStorageName,
        async createStorageInstance<RxDocType>(
            params: RxStorageInstanceCreationParams<RxDocType, InstanceCreationOptions>
        ): Promise<WrappedStorageInstance<RxDocType, Internals, InstanceCreationOptions>> {
            // Resolve FTS config: wrapper collections config first (no
            // `fts` keyword in the authored schema), schema keyword
            // extraction as the deprecated fallback for collections the
            // wrapper config does not name.
            const collectionConfig = collections?.[params.collectionName];
            let ftsConfig: ReturnType<typeof extractFlexSearchConfig>;
            let resolvedTagFields = tagFields ?? [];
            let resolvedDocToIndexedDocument = docToIndexedDocument;
            let resolvedCreateTransformContext = createTransformContext;
            if (collectionConfig) {
                // A named collection is authoritative, including an
                // explicit empty fields list (opt out of indexing, no
                // schema fallback, other settings simply unused).
                ftsConfig = collectionConfig.fields.length > 0
                    ? {
                        primaryPath: getPrimaryFieldOfPrimaryKey(params.schema.primaryKey),
                        fields: collectionConfig.fields.map(row => ({
                            field: row.field,
                            config: validateFtsFieldConfig(row.field, row.config ?? {})
                        }))
                    }
                    : null;
                resolvedTagFields = collectionConfig.tagFields ?? resolvedTagFields;
                resolvedDocToIndexedDocument = collectionConfig.docToIndexedDocument ?? resolvedDocToIndexedDocument;
                resolvedCreateTransformContext = collectionConfig.createTransformContext ?? resolvedCreateTransformContext;
            } else {
                ftsConfig = extractFlexSearchConfig(params.schema);
            }
            if (!ftsConfig) {
                // No FTS fields - pass through unchanged
                return await storage.createStorageInstance(params as any) as WrappedStorageInstance<
                    RxDocType,
                    Internals,
                    InstanceCreationOptions
                >;
            }

            // Clean up any existing state
            await removeFlexSearchState(params.databaseName, params.collectionName);

            // Strip FTS keywords from schema before passing to underlying storage
            const childSchema = stripFlexSearchSchemaKeywords(params.schema);

            const instance = await storage.createStorageInstance(
                Object.assign({}, params, {
                    schema: childSchema as typeof params.schema
                }) as typeof params
            ) as WrappedStorageInstance<RxDocType, Internals, InstanceCreationOptions>;

            // Create FlexSearch index
            const flexIndex = createFlexSearchIndex(
                ftsConfig.primaryPath,
                ftsConfig.fields,
                defaultIndexOptions,
                resolvedTagFields
            );

            // Create meta storage for snapshots only when persistence was
            // configured. Without it the wrapper is purely in-memory and
            // must not create a meta collection or write snapshots.
            const metaStorage = persistence === undefined
                ? undefined
                : await storage.createStorageInstance({
                    databaseInstanceToken: params.databaseInstanceToken,
                    databaseName: params.databaseName,
                    collectionName: FLEXSEARCH_META_COLLECTION_PREFIX + params.collectionName,
                    schema: getFlexSearchMetaSchema(params.password),
                    options: params.options,
                    multiInstance: params.multiInstance,
                    password: params.password,
                    devMode: params.devMode
                }) as FlexSearchRuntimeState['metaStorage'];

            // Initialize runtime state
            const state: FlexSearchRuntimeState = {
                index: flexIndex,
                primaryPath: ftsConfig.primaryPath,
                indexedFields: ftsConfig.fields.map(f => f.field),
                databaseName: params.databaseName,
                collectionName: params.collectionName,
                debug,
                defaultSearchLimit,
                metaStorage,
                // Replaced synchronously below, before the state is
                // observable to any awaiter outside this tick.
                ready: Promise.resolve(),
                databaseInstanceToken: params.databaseInstanceToken,
                tagFields: resolvedTagFields,
                schemaHash: computeSchemaHash(params.schema, defaultIndexOptions, resolvedTagFields, ftsConfig.fields),
                metaDocumentId: FLEXSEARCH_META_DOC_ID,
                fieldConfigs: ftsConfig.fields,
                defaultIndexOptions: defaultIndexOptions ?? {},
                docToIndexedDocument: resolvedDocToIndexedDocument,
                createTransformContext: resolvedCreateTransformContext,
                onWrite
            };

            setFlexSearchState(params.databaseName, params.collectionName, state);

            // Initialize from persisted snapshot or rebuild through the
            // write queue, so write catch-ups enqueued after this point
            // run only after initialization has completed. `ready` is
            // retained for the state's lifetime and can always be awaited.
            state.ready = enqueueStateWork(state, () => initializeIndexState(
                state,
                instance,
                params.databaseInstanceToken
            ));

            // Keep index in sync after writes by catching up from the last checkpoint.
            const originalInstanceBulkWrite = instance.bulkWrite.bind(instance);
            instance.bulkWrite = async (documentWrites: any[], context: string) => {
                const writeResult = await originalInstanceBulkWrite(documentWrites, context);
                void enqueueStateWork(state, async () => {
                    const hadChanges = await catchUpFromCheckpoint(state, instance, state.checkpoint);
                    if (hadChanges && persistence) {
                        schedulePersistence(state, persistence, params.databaseInstanceToken);
                    }
                });
                return writeResult;
            };

            // Wrap storage instance to hook close/remove
            // Use childSchema (fts keywords stripped) not params.schema, so AJV
            // strict mode never sees the custom `fts` keyword on bulkWrite.
            const wrappedInstance = wrapRxStorageInstance<RxDocType>(
                childSchema as any,
                instance as any,
                doc => doc as any,
                doc => doc as any
            );

            // Attach FlexSearch state to wrapped instance so it's accessible from collection
            (wrappedInstance as any)._flexSearchState = state;

            // Hook cleanup into close/remove
            const originalClose = wrappedInstance.close.bind(wrappedInstance);
            wrappedInstance.close = async () => {
                // Persist the tail since the last debounced snapshot
                // before the timer is cleared and state is removed.
                await flushPersistence(state);
                await removeFlexSearchState(params.databaseName, params.collectionName);
                return await originalClose();
            };

            const originalRemove = wrappedInstance.remove.bind(wrappedInstance);
            wrappedInstance.remove = async () => {
                await removeFlexSearchState(params.databaseName, params.collectionName);
                return await originalRemove();
            };

            return wrappedInstance as WrappedStorageInstance<RxDocType, Internals, InstanceCreationOptions>;
        }
    });
}

/**
 * RxDB plugin export.
 * Registers query hook and collection prototype extensions.
 */
export const RxDBFlexSearchPlugin: RxPlugin = {
    name: 'flexsearch',
    rxdb: true,
    prototypes: {
        RxCollection: (proto: object) => {
            const collectionProto = proto as FlexSearchCollectionPrototype;
            if (!collectionProto.fts) {
                collectionProto.fts = function (
                    queryOrOptions?: string | FlexSearchSearchOptions,
                    selector?: Record<string, unknown>
                ) {
                    const database = (this as any).database;
                    const collectionName = (this as any).name;
                    const flexSearchState = getFlexSearchState(database.name, collectionName);

                    if (!flexSearchState) {
                        // Fallback: no FTS configured, pass $fts through to the query rewrite hook
                        return this.find({
                            selector: {
                                ...(selector || {}),
                                $fts: (queryOrOptions ?? '') as never
                            }
                        });
                    }

                    const matchingIds = searchFlexIds(flexSearchState, queryOrOptions);
                    const primaryPath = this.schema.primaryPath as string;
                    // Compose through the same $and logic as the $fts
                    // selector path: a caller-supplied primary-key
                    // constraint in `selector` intersects with the
                    // candidate set instead of being overwritten.
                    return this.find({
                        selector: composePrimaryKeyInSelector(selector || {}, primaryPath, matchingIds)
                    });
                };
            }
        }
    },
    overwritable: {},
    hooks: {
        prePrepareRxQuery: {
            after: (args) => {
                rewriteFtsQueryObject(args);
            }
        },
        prePrepareQuery: {
            after: (args: RxPluginPrePrepareQueryArgs) => {
                rewriteFtsSelector(args);
            }
        }
    }
};

/**
 * Re-export runtime state utilities for testing and debugging.
 */
export { getFlexSearchState, awaitFlexSearchIdle } from './runtime.ts';

function preparedReindexContext(
    state: FlexSearchRuntimeState,
    options?: FlexSearchReindexOptions
): FlexSearchTransformContext | undefined {
    return options?.contextValue !== undefined
        ? {
            databaseName: state.databaseName,
            collectionName: state.collectionName,
            context: options.contextValue
        }
        : undefined;
}

/**
 * Fan-out/reindex channel: re-indexes one raw stored document through
 * the collection transform on that collection's write queue, so it is
 * serialised against catch-ups and persisted snapshots. Awaiting the
 * returned promise (or awaitFlexSearchIdle) covers the reindex. A
 * deleted document or a null transform result removes it from the
 * index. No-op when the collection has no FTS state. Error contract:
 * this queued variant resolves (never rejects) when the reindex
 * throws — the queue logs the failure and sets state.failed — while
 * reindexDocumentInline propagates the error to its caller.
 *
 * Do not await this from inside the same collection's queued unit
 * (for example its onWrite fan-out): that deadlocks against the unit
 * itself. Use reindexDocumentInline there instead.
 */
export async function enqueueReindex(
    databaseName: string,
    collectionName: string,
    documentData: Record<string, unknown>,
    options?: FlexSearchReindexOptions
): Promise<void> {
    const state = getFlexSearchState(databaseName, collectionName);
    if (!state) {
        return;
    }
    await enqueueStateWork(state, async () => {
        await reindexDocument(state, documentData, preparedReindexContext(state, options));
    });
}

/**
 * Re-indexes one document inline, without queueing. For callers
 * already running inside that collection's queued catch-up unit (the
 * onWrite fan-out for same-collection referrers), where queueing and
 * awaiting enqueueReindex would deadlock. No-op without FTS state.
 * Unlike the queued enqueueReindex, errors propagate to the caller.
 */
export async function reindexDocumentInline(
    databaseName: string,
    collectionName: string,
    documentData: Record<string, unknown>,
    options?: FlexSearchReindexOptions
): Promise<void> {
    const state = getFlexSearchState(databaseName, collectionName);
    if (!state) {
        return;
    }
    await reindexDocument(state, documentData, preparedReindexContext(state, options));
}

/**
 * Ranked candidate ids for a search, before storage: deduplicated in
 * the order the FlexSearch Document search produced them. Exported for
 * adapters that need ranking (for example to re-order results). Note
 * that carrying these ids through a storage query as a primary-key
 * `$in` does not preserve this order: storage returns documents in
 * storage order, so ranked presentation must re-order by these ids.
 */
export { searchFlexIds };

/**
 * Export all types.
 */
export * from './types.ts';
