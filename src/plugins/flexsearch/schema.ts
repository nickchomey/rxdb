/**
 * Schema utilities for FlexSearch plugin.
 * Handles FTS config extraction, schema keyword stripping, and meta schema generation.
 */

import { fillWithDefaultSettings, getPrimaryFieldOfPrimaryKey } from '../../rx-schema-helper.ts';
import { newRxError } from '../../rx-error.ts';
import { flatClone } from '../utils/index.ts';
import type { RxDocumentData, RxJsonSchema } from '../../types/index.d.ts';
import type { FlexSearchFieldConfig, FlexSearchMetaDocument } from './types.ts';
import { FLEXSEARCH_LIB_VERSION, FLEXSEARCH_META_VERSION } from './types.ts';

/**
 * Extracts FlexSearch configuration from schema field definitions.
 * Returns null if no fields have `fts` config.
 */
const FTS_TOKENIZE_VALUES = ['strict', 'forward', 'reverse', 'bidirectional', 'full', 'tolerant'];
const FTS_ENCODER_VALUES = ['Exact', 'Default', 'Normalize', 'LatinBalance', 'LatinAdvanced', 'LatinExtra', 'LatinSoundex', 'CJK'];

/**
 * Validates one field's `fts` config value. A present-but-malformed
 * config (boolean form, array, wrongly-typed or nested-object option
 * values) throws FTS2 instead of being silently ignored — silently
 * skipping it would leave the field unindexed with no signal.
 * Unknown option keys are tolerated for forward compatibility.
 */
export function validateFtsFieldConfig(fieldName: string, ftsConfig: unknown): FlexSearchFieldConfig {
    const malformed = () => newRxError('FTS2', { fieldName, ftsValue: ftsConfig as any });
    if (!ftsConfig || typeof ftsConfig !== 'object' || Array.isArray(ftsConfig)) {
        throw malformed();
    }
    const config = ftsConfig as Record<string, unknown>;
    if (config.tokenize !== undefined && !FTS_TOKENIZE_VALUES.includes(config.tokenize as string)) {
        throw malformed();
    }
    if (config.encoder !== undefined && !FTS_ENCODER_VALUES.includes(config.encoder as string)) {
        throw malformed();
    }
    if (config.resolution !== undefined && typeof config.resolution !== 'number') {
        throw malformed();
    }
    if (config.minlength !== undefined && typeof config.minlength !== 'number') {
        throw malformed();
    }
    if (config.cache !== undefined && typeof config.cache !== 'boolean' && typeof config.cache !== 'number') {
        throw malformed();
    }
    if (config.async !== undefined && typeof config.async !== 'boolean') {
        throw malformed();
    }
    if (config.score !== undefined && typeof config.score !== 'function') {
        throw malformed();
    }
    if (config.context !== undefined) {
        if (typeof config.context === 'boolean') {
            // valid shorthand form
        } else if (config.context && typeof config.context === 'object' && !Array.isArray(config.context)) {
            const context = config.context as Record<string, unknown>;
            if (context.resolution !== undefined && typeof context.resolution !== 'number') {
                throw malformed();
            }
            if (context.depth !== undefined && typeof context.depth !== 'number') {
                throw malformed();
            }
            if (context.bidirectional !== undefined && typeof context.bidirectional !== 'boolean') {
                throw malformed();
            }
        } else {
            throw malformed();
        }
    }
    return ftsConfig as FlexSearchFieldConfig;
}

/**
 * @deprecated Prefer per-collection field configuration in the wrapper
 * config (`collections`), which keeps the `fts` keyword out of authored
 * schemas. Keyword extraction is kept as a fallback for collections not
 * named in the wrapper config.
 */
export function extractFlexSearchConfig<RxDocType>(schema: RxJsonSchema<RxDocType>): {
    fields: Array<{ field: string; config: FlexSearchFieldConfig }>;
    primaryPath: string;
} | null {
    const primaryPath = getPrimaryFieldOfPrimaryKey(schema.primaryKey);
    const fields: Array<{ field: string; config: FlexSearchFieldConfig }> = [];

    Object.entries(schema.properties).forEach(([fieldName, fieldDefinition]) => {
        if (!fieldDefinition || typeof fieldDefinition !== 'object') {
            return;
        }
        const fieldRecord = fieldDefinition as Record<string, unknown>;
        if (!('fts' in fieldRecord) || fieldRecord.fts === undefined) {
            return;
        }
        fields.push({
            field: fieldName,
            config: validateFtsFieldConfig(fieldName, fieldRecord.fts)
        });
    });

    return fields.length === 0 ? null : { fields, primaryPath };
}

/**
 * Strips `fts` keywords from schema to prevent AJV validation errors.
 * The underlying storage doesn't know about FlexSearch config.
 */
export function stripFlexSearchSchemaKeywords<RxDocType>(
    schema: RxJsonSchema<RxDocType>
): RxJsonSchema<RxDocType> {
    const childSchema = flatClone(schema);
    childSchema.properties = flatClone(childSchema.properties);

    Object.entries(childSchema.properties).forEach(([fieldName, fieldDefinition]) => {
        if (!fieldDefinition || typeof fieldDefinition !== 'object' || !('fts' in fieldDefinition)) {
            return;
        }
        const clonedDefinition = flatClone(fieldDefinition as Record<string, unknown>);
        delete clonedDefinition.fts;
        (childSchema.properties as Record<string, unknown>)[fieldName] = clonedDefinition;
    });

    return childSchema;
}

/**
 * Generates the schema for FlexSearch metadata storage.
 * Stores serialized index snapshots and checkpoints.
 *
 * When a password is present the snapshot payload is declared as an
 * encrypted path (`encrypted: ['serialized']`). The encryption storage
 * wrapper then encrypts the payload string at rest (it JSON-stringifies
 * the value before AES), replacing the property definition with a plain
 * string schema. Without an encryption-wrapped storage the declaration
 * is inert and the string payload is stored as-is.
 */
export function getFlexSearchMetaSchema(password?: string): RxJsonSchema<RxDocumentData<FlexSearchMetaDocument>> {
    const schema = fillWithDefaultSettings<FlexSearchMetaDocument>({
        title: 'RxDBFlexSearchMeta',
        primaryKey: 'id',
        type: 'object',
        version: 0,
        additionalProperties: false,
        properties: {
            id: {
                type: 'string',
                maxLength: 120
            },
            serialized: {
                type: 'string'
            },
            checkpointId: {
                type: 'string'
            },
            checkpointLwt: {
                type: 'number',
                minimum: 0,
                maximum: 9999999999999999,
                multipleOf: 0.01
            },
            version: {
                type: 'number',
                minimum: 1,
                maximum: 999999,
                multipleOf: 1
            },
            timestamp: {
                type: 'number',
                minimum: 0,
                maximum: 9999999999999999,
                multipleOf: 0.01
            },
            schemaHash: {
                type: 'string'
            }
        },
        indexes: [
            ['timestamp']
        ],
        required: ['id', 'version', 'timestamp']
    });
    if (password) {
        schema.encrypted = ['serialized'];
    }
    return schema;
}

/**
 * Removes function values (and keys holding only functions) from an
 * index-options value so the result is JSON-stable for fingerprinting.
 * Function-valued options (score, custom encoder/filter) affect the
 * built index but cannot be represented in a stored fingerprint.
 */
function stripFunctionsForFingerprint(value: unknown): unknown {
    if (typeof value === 'function') {
        return undefined;
    }
    if (Array.isArray(value)) {
        return value.map(item => stripFunctionsForFingerprint(item) ?? null);
    }
    if (value && typeof value === 'object') {
        const result: Record<string, unknown> = {};
        Object.entries(value as Record<string, unknown>).forEach(([key, entryValue]) => {
            const stripped = stripFunctionsForFingerprint(entryValue);
            if (stripped !== undefined) {
                result[key] = stripped;
            }
        });
        return result;
    }
    return value;
}

/**
 * Computes a fingerprint of everything that shapes the built index:
 * the schema, the wrapper's default index options (minus functions),
 * the meta format version and the FlexSearch library version.
 * A snapshot whose fingerprint differs is never restored; the index
 * is rebuilt from storage instead.
 */
export function computeSchemaHash<RxDocType>(
    schema: RxJsonSchema<RxDocType>,
    defaultIndexOptions?: Partial<FlexSearchFieldConfig>,
    tagFields?: string[],
    fieldConfigs?: Array<{ field: string; config: FlexSearchFieldConfig }>
): string {
    return JSON.stringify({
        version: schema.version,
        primaryKey: schema.primaryKey,
        indexes: schema.indexes,
        properties: schema.properties,
        defaultIndexOptions: stripFunctionsForFingerprint(defaultIndexOptions ?? {}) ?? {},
        tagFields: tagFields ?? [],
        // Resolved field configs: when fields come from the wrapper
        // config they are not in the schema properties, so without this
        // a field-config change would wrongly restore an old snapshot.
        // Including the schema-extracted configs too changes the hash
        // once for existing snapshots (they rebuild, never corrupt).
        fieldConfigs: stripFunctionsForFingerprint(fieldConfigs ?? []) ?? [],
        metaVersion: FLEXSEARCH_META_VERSION,
        flexsearchVersion: FLEXSEARCH_LIB_VERSION
    });
}
