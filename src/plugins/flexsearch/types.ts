import type { Document as FlexSearchDocument } from 'flexsearch';
import type { RxStorage, RxStorageDefaultCheckpoint, RxStorageInstance } from '../../types/index.d.ts';

export type FlexSearchIndexValue = string | number | boolean | null;

export type FlexSearchIndexedDocument = Record<
    string,
    FlexSearchIndexValue | FlexSearchIndexValue[]
>;

/**
 * FlexSearch configuration for a single indexed field.
 * This intentionally mirrors the subset of FlexSearch Document field options
 * that we allow inside schema `fts` metadata.
 */
export type FlexSearchFieldConfig = {
    tokenize?: 'strict' | 'forward' | 'reverse' | 'bidirectional' | 'full' | 'tolerant';
    /**
     * Built-in encoder name. Corresponds to the `Charset.*` presets in FlexSearch
     * (e.g. `Charset.LatinAdvanced`). Use `'LatinSoundex'` for phonetic/fuzzy search.
     */
    encoder?: 'Exact' | 'Default' | 'Normalize' | 'LatinBalance' | 'LatinAdvanced' | 'LatinExtra' | 'LatinSoundex' | 'CJK';
    /**
     * Number of index resolution slots. Higher values allow finer relevance scoring.
     * Boost a field's relevance relative to others by giving it a higher resolution.
     * E.g. title: resolution 9, content: resolution 3 makes title matches rank higher.
     */
    resolution?: number;
    context?: boolean | {
        resolution?: number;
        depth?: number;
        bidirectional?: boolean;
    };
    minlength?: number;
    cache?: boolean | number;
    async?: boolean;
    /**
     * Custom scoring function applied at **index time** when a document is added.
     * Called per term per document. Return a value from `0` (highest priority) up to
     * `resolution` (lowest priority). FlexSearch stores the term in the corresponding
     * score bucket, controlling how early in the result array the document appears.
     *
     * Signature mirrors FlexSearch's `IndexOptions.score`:
     *   `(content, term, termIndex, partial, partialIndex) => number`
     */
    score?: (content: string[], term: string, termIndex: number, partial: string, partialIndex: number) => number;
};

/**
 * Options passed directly to FlexSearch Document.search().
 * Mirrors FlexSearch's SearchOptions + DocumentSearchOptions.
 *
 * When passed as the first argument to fts(), the `query` property carries the search term.
 * This matches FlexSearch's own `search(options)` overload where options.query is the term.
 */
export type FlexSearchSearchOptions = {
    /** The search query string. Use this when passing a full options object instead of a bare string. */
    query?: string;
    /** Maximum number of results to return. */
    limit?: number;
    /** Number of results to skip (for pagination). */
    offset?: number;
    /** Enable suggestion mode — returns results even for partial/unmatched terms (fuzzy). */
    suggest?: boolean;
    /** Override the resolution (scoring granularity) for this search. */
    resolution?: number;
    /** Enable contextual/phrase search mode. */
    context?: boolean;
    /** Use the search result cache. */
    cache?: boolean;
    /**
     * Tag filter: `{ fieldName: tagValue }`.
     * Only returns documents matching the given tag.
     */
    tag?: Record<string, string> | Array<Record<string, string>>;
    /**
     * Include full document data alongside IDs in the raw FlexSearch result.
     * Our ID extraction handles enriched results; the doc data is ignored.
     */
    enrich?: boolean;
    /**
     * Search only the given single field and return a flat result array.
     * Equivalent to `field` but produces a simpler (un-grouped) result shape.
     */
    pluck?: string;
    /**
     * Merge multi-field results into a single array grouped by document ID.
     * Each result item has `{ id, field[] }`. Our extraction reads `id` directly.
     */
    merge?: boolean;
    /**
     * Scoring multiplier applied at **search time** by the FlexSearch Resolver during
     * multi-field result intersect/union. Higher values shift matching documents into
     * higher-priority score buckets, making them appear earlier in the merged result.
     *
     * Maps to `ResolverOptions.boost` in FlexSearch's internal resolver chain.
     */
    boost?: number;
    /**
     * Per-field search descriptors, each with their own `query`, `boost`, `limit`, etc.
     * Allows different boost weights per field in a single Document.search() call.
     * E.g. `[{ field: 'title', query: 'term', boost: 5 }, { field: 'content', query: 'term' }]`
     */
    field?: string | string[] | Array<{ field: string; query?: string; boost?: number; limit?: number; suggest?: boolean }>;
};

export type FlexSearchPersistenceConfig = {
    minDebounce?: number;
    maxDebounce?: number;
    adaptive?: boolean;
};

export type FlexSearchWrapperConfig = {
    storage: RxStorage<unknown, unknown>;
    persistence?: FlexSearchPersistenceConfig;
    defaultIndexOptions?: Partial<FlexSearchFieldConfig>;
    /**
     * Search limit applied when a caller supplies no limit of its own
     * (bare string queries and options objects without a limit).
     * When unset, FlexSearch's own default of 100 results per field
     * applies, including for bare string queries.
     */
    defaultSearchLimit?: number;
    /**
     * Document fields registered as FlexSearch tags at index creation
     * (Document `tag` descriptor). Searches can then filter with the
     * `tag` search option, e.g. fts({ query, tag: { lastName: 'Red' } }).
     * Tag fields need not be indexed fields themselves.
     */
    tagFields?: string[];
    debug?: boolean;
};

/**
 * Versioned wrapper around the bulk-JSON index payload stored in the
 * meta document's `serialized` string field. The payload itself is the
 * data-only output of FlexSearch's exportDocumentBulk(false) (a JSON
 * array of [key, data] entries): restoring it never executes stored code.
 */
export type FlexSearchSnapshotWrapper = {
    version: number;
    schemaHash: string;
    flexsearchVersion: string;
    checkpoint?: RxStorageDefaultCheckpoint;
    payload: string;
};

export type FlexSearchMetaDocument = {
    id: string;
    serialized?: string;
    checkpointId?: string;
    checkpointLwt?: number;
    version: number;
    timestamp: number;
    schemaHash?: string;
};

export type FlexSearchMetaDocumentData = FlexSearchMetaDocument & {
    _attachments: Record<PropertyKey, never>;
    _deleted: boolean;
    _meta: {
        lwt: number;
    };
    _rev: string;
};

export type FlexSearchMetaStorageInstance = RxStorageInstance<
    FlexSearchMetaDocument,
    unknown,
    unknown,
    RxStorageDefaultCheckpoint
>;

export type FlexSearchRuntimeState = {
    index: FlexSearchDocument<FlexSearchIndexedDocument, false, false>;
    primaryPath: string;
    indexedFields: string[];
    databaseName: string;
    collectionName: string;
    debug?: boolean;
    defaultSearchLimit?: number;
    databaseInstanceToken: string;
    tagFields?: string[];
    /**
     * Resolves when index initialization (snapshot restore or rebuild,
     * including catch-up) has completed. Initialization runs through
     * the same write queue as write catch-ups, so awaiting `ready`
     * also guarantees all writes made during initialization are indexed.
     * Never cleared, so it can be awaited at any time after creation.
     */
    ready: Promise<void>;
    checkpoint?: RxStorageDefaultCheckpoint;
    writeQueue?: Promise<void>;
    metaStorage?: FlexSearchMetaStorageInstance;
    persistenceTimer?: ReturnType<typeof setTimeout>;
    changesSinceLastPersist?: number;
    firstChangeAt?: number;
    dynamicDebounceMs?: number;
    schemaHash: string;
    metaDocumentId: string;
    /**
     * Per-field FlexSearch configs extracted from the schema, retained
     * so snapshot restore can build a scratch index with exactly the
     * same shape before swapping it in.
     */
    fieldConfigs: Array<{ field: string; config: FlexSearchFieldConfig }>;
    defaultIndexOptions?: Partial<FlexSearchFieldConfig>;
};

export const FLEXSEARCH_META_VERSION = 2;

/**
 * Version of the FlexSearch library this plugin was built against.
 * The fork exports no runtime version, so this mirrors `version` in
 * the sibling flexsearch package.json and is part of the snapshot
 * fingerprint: a payload written by another library version is not
 * restored. Bump together with the flexsearch dependency.
 */
export const FLEXSEARCH_LIB_VERSION = '0.8.215';
