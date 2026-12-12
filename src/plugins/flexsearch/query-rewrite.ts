/**
 * FlexSearch query rewriting.
 * Intercepts RxDB queries and rewrites $fts selectors to primaryKey $in filters.
 *
 * Limitation: the rewrite captures the candidate id set when the query
 * is created. A live subscription (query.$) therefore never gains
 * documents that start matching after creation, even though a newly
 * created query finds them once the index catches up (exec() on the
 * same RxQuery reuses the frozen set). See the plugin header in index.ts.
 */

import { flatClone } from '../utils/index.ts';
import { newRxError } from '../../rx-error.ts';
import type { MangoQuerySelector } from '../../types/index.d.ts';
import type { RxPluginPrePrepareQueryArgs, RxPluginPrePrepareRxQueryArgs } from '../../types/rx-plugin.d.ts';
import type { FlexSearchRuntimeState, FlexSearchSearchOptions } from './types.ts';
import { getFlexSearchState } from './runtime.ts';

/**
 * FlexSearch selector type with $fts operator.
 * The $fts value can be:
 * - A plain string: used directly as the search query.
 * - An object with $eq: coerced to a plain string (legacy equality form).
 * - A FlexSearchSearchOptions object: passed directly to FlexSearch (use `query` property for the term).
 */
type FlexSearchSelector = MangoQuerySelector<Record<string, unknown>> & {
    $fts?: unknown;
};

/**
 * RxQuery with collection property (runtime only, not in declared type).
 */
type RxQueryWithCollection = {
    collection: {
        database: { name: string };
        name: string;
        schema: { primaryPath: string };
    };
};

/**
 * Rewrites RxDB query selector to replace $fts with primaryKey $in filter.
 * This is the core query integration point for the plugin.
 *
 * Flow:
 * 1. Extract $fts value from selector (string, legacy $eq, or full options object)
 * 2. Search FlexSearch index for matching IDs
 * 3. Remove $fts from selector
 * 4. Inject primaryKey: { $in: [...matchingIds] }
 * 5. Sync rewritten query back to RxQuery for event-reduce
 */
export function rewriteFtsSelector(args: RxPluginPrePrepareQueryArgs): void {
    // Safety check: ensure args exists and has mangoQuery
    if (!args || !args.mangoQuery || !args.mangoQuery.selector) {
        return;
    }

    // Extract collection from RxQuery (exists at runtime)
    const collection = (args.rxQuery as any).collection as RxQueryWithCollection['collection'];

    const rewritten = buildRewrittenSelector(
        args.mangoQuery.selector as FlexSearchSelector,
        collection.database.name,
        collection.name,
        collection.schema.primaryPath
    );
    if (!rewritten) {
        return;
    }
    args.mangoQuery.selector = rewritten;
    syncRewrittenMangoQuery(args);
}

/**
 * Rewrites $fts in a query object at RxQuery creation time
 * (prePrepareRxQuery hook). Trunk's exec path builds the
 * event-reduce query matcher from the normalized query before
 * getPreparedQuery() runs the prePrepareQuery hooks, so the
 * rewrite has to happen before the RxQuery is constructed.
 */
export function rewriteFtsQueryObject(args: RxPluginPrePrepareRxQueryArgs): void {
    const queryObj = args.queryObj;
    if (!queryObj || typeof queryObj !== 'object' || Array.isArray(queryObj)) {
        return;
    }
    const selector = (queryObj as { selector?: FlexSearchSelector }).selector;
    if (!selector || typeof selector !== 'object') {
        return;
    }
    const collection = args.collection as unknown as RxQueryWithCollection['collection'];
    const rewritten = buildRewrittenSelector(
        selector,
        collection.database.name,
        collection.name,
        collection.schema.primaryPath
    );
    if (rewritten) {
        (queryObj as { selector: unknown }).selector = rewritten;
    }
}

function buildRewrittenSelector(
    selector: FlexSearchSelector,
    databaseName: string,
    collectionName: string,
    collectionPrimaryPath: string
): MangoQuerySelector<Record<string, unknown>> | undefined {
    if (!Object.prototype.hasOwnProperty.call(selector, '$fts')) {
        return undefined;
    }
    const ftsValue = selector.$fts;

    // Normalize $fts value to string or FlexSearchSearchOptions:
    //   $fts: "term"           → search("term")
    //   $fts: { $eq: "term" }  → search("term") (legacy RxDB equality form)
    //   $fts: { query: "term", … } → search(options) — options.query carries the search term
    // Anything else is a malformed selector and must not silently pass through.
    let queryOrOptions: string | FlexSearchSearchOptions;
    if (typeof ftsValue === 'string') {
        queryOrOptions = ftsValue;
    } else if (ftsValue && typeof ftsValue === 'object' && !Array.isArray(ftsValue)) {
        const valueRecord = ftsValue as Record<string, unknown>;
        if (Object.prototype.hasOwnProperty.call(valueRecord, '$eq')) {
            if (typeof valueRecord.$eq !== 'string') {
                throw newRxError('FTS1', { ftsValue: ftsValue as any });
            }
            queryOrOptions = valueRecord.$eq;
        } else if (typeof valueRecord.query === 'string') {
            queryOrOptions = ftsValue as FlexSearchSearchOptions;
        } else {
            throw newRxError('FTS1', { ftsValue: ftsValue as any });
        }
    } else {
        throw newRxError('FTS1', { ftsValue: ftsValue as any });
    }

    const state = getFlexSearchState(
        databaseName,
        collectionName
    );
    const primaryPath = state ? state.primaryPath : collectionPrimaryPath;

    // Without FTS state the collection has no index, so $fts can never
    // match: rewrite to an empty primary-key $in instead of dropping
    // the $fts condition and returning unrelated documents.
    let matchingIds: string[] = [];
    if (state) {
        matchingIds = searchFlexIds(state, queryOrOptions);
    }
    const baseSelector = flatClone(selector);
    delete baseSelector.$fts;

    return composePrimaryKeyInSelector(baseSelector, primaryPath, matchingIds);
}

/**
 * Composes a primary-key `$in` candidate set into a selector. When the
 * selector already carries a primary-key constraint, both constraints
 * are kept under `$and` so the caller's constraint intersects with the
 * candidate set instead of being overwritten by it. Shared by the
 * `$fts` selector rewrite and the `collection.fts()` helper. The `$in`
 * order (the search ranking) is not preserved through storage: the
 * returned documents follow storage order, not candidate order.
 */
export function composePrimaryKeyInSelector(
    selector: Record<string, unknown>,
    primaryPath: string,
    matchingIds: string[]
): MangoQuerySelector<Record<string, unknown>> {
    const idSelector: MangoQuerySelector<Record<string, unknown>> = {
        [primaryPath]: {
            $in: matchingIds
        }
    };

    if (!Object.prototype.hasOwnProperty.call(selector, primaryPath)) {
        return {
            ...selector,
            ...idSelector
        } as MangoQuerySelector<Record<string, unknown>>;
    }

    const baseSelector = { ...selector };
    const primarySelector = baseSelector[primaryPath];
    delete baseSelector[primaryPath];
    return {
        $and: [
            baseSelector,
            {
                [primaryPath]: primarySelector
            },
            idSelector
        ]
    } as MangoQuerySelector<Record<string, unknown>>;
}

/**
 * Searches the FlexSearch index and returns a flat deduplicated array of matching document IDs.
 *
 * Accepts either a plain query string or a FlexSearchSearchOptions object.
 * When an options object is passed, FlexSearch's own argument normalization handles it
 * (options.query carries the search term). This mirrors FlexSearch's own search() overloads.
 *
 * Handles all FlexSearch Document search result formats:
 * - Standard:  [{ field, result: [id, ...] }, ...]  (default, enrich: false)
 * - Enriched:  [{ field, result: [{ id, doc }, ...] }, ...]  (enrich: true)
 * - Merged:    [{ id, field[], ... }, ...]  (merge: true)
 * - Flat:      [id, ...]  (Index search, or pluck)
 *
 * FlexSearch errors are not caught here: they propagate to the
 * query caller instead of being masked as an empty result.
 *
 * The returned ids are ranked: deduplicated in search-result order.
 * That ranking exists only pre-storage — once the ids travel through
 * a primary-key `$in` selector, storage order takes over and the
 * `$in` order is not preserved in the returned documents.
 */
export function searchFlexIds(
    state: FlexSearchRuntimeState,
    queryOrOptions: string | FlexSearchSearchOptions = ''
): string[] {
    // Apply the wrapper-configured default limit only when the caller
    // supplied none. Without a configured default the query is passed
    // through unchanged, so FlexSearch's own default (100) applies to
    // bare string queries exactly as before.
    let effectiveQueryOrOptions: string | FlexSearchSearchOptions = queryOrOptions;
    if (state.defaultSearchLimit !== undefined) {
        if (typeof queryOrOptions === 'string') {
            effectiveQueryOrOptions = {
                query: queryOrOptions,
                limit: state.defaultSearchLimit
            };
        } else if (queryOrOptions.limit === undefined) {
            effectiveQueryOrOptions = {
                ...queryOrOptions,
                limit: state.defaultSearchLimit
            };
        }
    }
    const searchResult = state.index.search(effectiveQueryOrOptions as any);

    if (!Array.isArray(searchResult) || searchResult.length === 0) {
        return [];
    }

    const idSet = new Set<string>();
    const firstRow = searchResult[0];

    if (typeof firstRow === 'string' || typeof firstRow === 'number') {
        // Flat format: plain ID array (Index search or pluck)
        for (const id of searchResult as unknown[]) {
            if (typeof id === 'string' || typeof id === 'number') {
                idSet.add(String(id));
            }
        }
    } else if (firstRow && typeof firstRow === 'object') {
        const first = firstRow as Record<string, unknown>;
        if ('result' in first && Array.isArray(first.result)) {
            // Standard Document format: [{ field, result: [id, ...] }, ...]
            // Also handles enrich:true where result items are { id, doc }
            for (const row of searchResult as Array<{ result: unknown[] }>) {
                for (const item of row.result) {
                    if (typeof item === 'string' || typeof item === 'number') {
                        idSet.add(String(item));
                    } else if (item && typeof item === 'object') {
                        const v = item as Record<string, unknown>;
                        if (v.id !== undefined) idSet.add(String(v.id));
                    }
                }
            }
        } else if (first.id !== undefined) {
            // Merged format (merge:true): [{ id, field[], doc? }, ...]
            for (const item of searchResult as Array<Record<string, unknown>>) {
                if (item.id !== undefined) idSet.add(String(item.id));
            }
        }
    }

    return Array.from(idSet);
}

/**
 * Syncs the rewritten mango query back to RxQuery.
 * Required for event-reduce to use the rewritten selector.
 */
function syncRewrittenMangoQuery(args: RxPluginPrePrepareQueryArgs): void {
    (args.rxQuery as unknown as { mangoQuery: typeof args.mangoQuery }).mangoQuery = flatClone(args.mangoQuery);
}
