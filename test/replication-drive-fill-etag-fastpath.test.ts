import assert from 'assert';
import {
    fillFileIfEtagMatches as driveFillFileIfEtagMatches,
    commitTransaction as driveCommitTransaction
} from '../src/plugins/replication-google-drive/index.ts';

/**
 * fillFileIfEtagMatches used to re-read the file after every
 * successful PUT - three requests per read in a browser (media,
 * v2 metadata for the etag, media again) - and to loop that re-read
 * up to ten times with lag waits while the served etag still equalled
 * the matched pre-write etag. On real Drive, whose metadata view can
 * lag a just-completed PUT, that is up to about eight seconds and
 * thirty extra requests per fill.
 *
 * The fixed fill accepts the etag from the PUT response itself (the
 * v2 upload returns the updated File resource, whose body carries
 * the new etag even when a browser hides the ETag header) and
 * returns the content it just wrote, like the OneDrive helper. Only
 * when the PUT response carries no etag does it fall back to exactly
 * one re-read; a stale etag from that read fails safe (the next
 * If-Match write gets a 412), and commitTransaction keeps its
 * ticket-29 own-marker retry for the transaction acquire case.
 *
 * The fetch stub models the lag at the test boundary: response
 * headers are hidden as in a browser, and the v2 metadata read can
 * serve the pre-write etag for a counted number of reads while the
 * media read already serves the new content.
 */

const realFetch = globalThis.fetch;

function jsonResponse(body: any, status = 200, headers: Record<string, string> = {}) {
    return new Response(JSON.stringify(body), {
        status,
        headers: { 'content-type': 'application/json', ...headers }
    });
}
/** Response with only CORS-safelisted headers, as a browser would expose it. */
function hiddenHeaderResponse(bodyText: string) {
    return new Response(bodyText, {
        status: 200,
        headers: { 'content-type': 'application/json' }
    });
}

const driveOptions: any = {
    oauthClientId: 'x',
    authToken: 'tok',
    apiEndpoint: 'https://drive.test',
    folderPath: 'app/vault',
    space: 'drive',
    transactionTimeout: 60000
};

type StubState = {
    puts: number;
    mediaReads: number;
    metadataReads: number;
    requests: number;
};

function installStub(handlers: {
    onPut: (state: StubState, init: any) => Response;
    servedEtag: (state: StubState) => string;
    mediaContent: () => string;
}) {
    const state: StubState = { puts: 0, mediaReads: 0, metadataReads: 0, requests: 0 };
    globalThis.fetch = ((url: any, init?: any) => {
        const u = String(url);
        state.requests++;
        if (u.includes('/upload/drive/v2/files/txfile')) {
            state.puts++;
            return handlers.onPut(state, init);
        }
        if (u.includes('alt=media')) {
            state.mediaReads++;
            return hiddenHeaderResponse(handlers.mediaContent());
        }
        if (u.includes('/drive/v2/files/txfile')) {
            state.metadataReads++;
            return jsonResponse({
                etag: handlers.servedEtag(state),
                fileSize: '2',
                createdDate: '2026-01-01T00:00:00.000Z'
            });
        }
        throw new Error('unexpected ' + u);
    }) as any;
    return state;
}

describe('replication-drive-fill-etag-fastpath.test.ts', function () {
    this.timeout(60 * 1000);
    afterEach(() => {
        globalThis.fetch = realFetch;
    });

    it('accepts the PUT response etag with no re-read even while metadata lags', async () => {
        const state = installStub({
            onPut: () => jsonResponse({ id: 'txfile', etag: '"put-etag"' }),
            // The metadata view lags forever in this scenario; the
            // fixed fill must not consult it at all.
            servedEtag: () => '"old-etag"',
            mediaContent: () => JSON.stringify({ createdAtClientTime: 42 })
        });
        const result = await driveFillFileIfEtagMatches(
            driveOptions,
            'txfile',
            '"old-etag"',
            { createdAtClientTime: 42 }
        );
        assert.strictEqual(result.status, 200);
        assert.strictEqual(result.etag, '"put-etag"');
        assert.deepStrictEqual(result.content, { createdAtClientTime: 42 });
        assert.strictEqual(state.requests, 1, 'expected only the PUT request');
        assert.strictEqual(state.mediaReads + state.metadataReads, 0);
    });

    it('caps the no-etag fallback at one re-read and returns the served etag', async () => {
        const state = installStub({
            // The PUT response carries no etag anywhere.
            onPut: () => hiddenHeaderResponse(''),
            // Lagging metadata: serves the pre-write etag twice, then
            // the new one. The pre-fix loop waited for the third read.
            servedEtag: (s) => s.metadataReads >= 3 ? '"new-etag"' : '"old-etag"',
            mediaContent: () => JSON.stringify({ createdAtClientTime: 42 })
        });
        const result = await driveFillFileIfEtagMatches(
            driveOptions,
            'txfile',
            '"old-etag"',
            { createdAtClientTime: 42 }
        );
        assert.strictEqual(result.status, 200);
        assert.strictEqual(result.etag, '"old-etag"', 'one capped re-read serves the lagging etag');
        assert.strictEqual(state.metadataReads, 1, 'expected exactly one metadata read');
        assert.strictEqual(state.requests, 4, 'expected PUT + media + metadata + media');
    });

    it('commitTransaction still clears its own marker after a stale-etag acquire (ticket 29 safety)', async () => {
        const state = installStub({
            onPut: (_s, init) => {
                const ifMatch = init?.headers?.['If-Match'];
                if (ifMatch === '"current-etag"') {
                    return hiddenHeaderResponse('');
                }
                return jsonResponse({ error: 'precondition failed' }, 412);
            },
            // First metadata read (the capped fill fallback) lags and
            // serves the pre-write etag; later reads are current.
            servedEtag: (s) => s.metadataReads >= 2 ? '"current-etag"' : '"old-etag"',
            mediaContent: () => JSON.stringify({ createdAtClientTime: 42 })
        });
        const fill = await driveFillFileIfEtagMatches(
            driveOptions,
            'txfile',
            '"old-etag"',
            { createdAtClientTime: 42 }
        );
        assert.strictEqual(fill.etag, '"old-etag"');
        const txInit: any = { transactionFile: { fileId: 'txfile' } };
        await driveCommitTransaction(driveOptions, txInit, {
            etag: fill.etag,
            createdAtClientTime: 42
        } as any);
        // Acquire PUT + refused clear with the stale etag + retry
        // clear with the current etag from the own-marker re-read.
        assert.strictEqual(state.puts, 3);
    });

    it('commitTransaction fails instead of clearing a stealer marker', async () => {
        const state = installStub({
            onPut: () => jsonResponse({ error: 'precondition failed' }, 412),
            servedEtag: () => '"stealer-etag"',
            mediaContent: () => JSON.stringify({ createdAtClientTime: 99999 })
        });
        const txInit: any = { transactionFile: { fileId: 'txfile' } };
        await assert.rejects(
            driveCommitTransaction(driveOptions, txInit, {
                etag: '"stale-etag"',
                createdAtClientTime: 12345
            } as any),
            (err: any) => err && err.code === 'GDR11'
        );
        assert.strictEqual(state.puts, 1);
    });

    it('a 412 fill returns the current content and etag without a lag loop', async () => {
        const state = installStub({
            onPut: () => jsonResponse({ error: 'precondition failed' }, 412),
            servedEtag: () => '"current-etag"',
            mediaContent: () => JSON.stringify({ createdAtClientTime: 7 })
        });
        const result = await driveFillFileIfEtagMatches(
            driveOptions,
            'txfile',
            '"old-etag"',
            { createdAtClientTime: 42 }
        );
        assert.strictEqual(result.status, 412);
        assert.strictEqual(result.etag, '"current-etag"');
        assert.deepStrictEqual(result.content, { createdAtClientTime: 7 });
        assert.strictEqual(state.puts, 1);
    });
});
