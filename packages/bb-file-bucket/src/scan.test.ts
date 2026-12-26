// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/**
 * Tests for scan() correctness — ensures user files are never silently
 * excluded by internal sidecar/version-directory filtering.
 */

import { test, describe, beforeEach, mock } from 'node:test';
import assert from 'node:assert';
import fs, { rmSync, existsSync, readdirSync, mkdirSync, symlinkSync, writeFileSync } from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { join, relative, resolve } from 'node:path';
import { Scope } from '@aws-cdk-blocks/core';
import { FileBucket } from './index.mock.js';
import type { ScanOptions } from './index.mock.js';

const scope = new Scope('scn');
// Applies on Windows only, where a directory link then needs no elevation but an absolute target.
const LINK_TYPE = 'junction';

beforeEach(() => {
	const dir = '.cdk-blocks/local/data';
	try {
		if (existsSync(dir)) {
			for (const entry of readdirSync(dir)) {
				if (entry.startsWith('scn-')) {
					rmSync(`${dir}/${entry}`, { recursive: true, force: true });
				}
			}
		}
	} catch {}
});

// ── Filenames containing internal marker substrings ─────────────────────────

describe('scan: user files with __versions__ in name', () => {
	test('file named "my__versions__backup.txt" is listed', async () => {
		const bucket = new FileBucket(scope, 'scan-v1');
		await bucket.put('my__versions__backup.txt', 'data');
		await bucket.put('normal.txt', 'data');

		const files: string[] = [];
		for await (const f of bucket.scan()) files.push(f.path);

		assert.ok(
			files.includes('my__versions__backup.txt'),
			`scan() should include user file with __versions__ in name. Got: ${JSON.stringify(files)}`,
		);
	});

	test('file in directory containing __versions__ is listed', async () => {
		const bucket = new FileBucket(scope, 'scan-v2');
		await bucket.put('logs/__versions__report/data.csv', 'csv');

		const files: string[] = [];
		for await (const f of bucket.scan()) files.push(f.path);

		assert.ok(
			files.includes('logs/__versions__report/data.csv'),
			`scan() should include file in __versions__-named directory. Got: ${JSON.stringify(files)}`,
		);
	});

	test('internal version directories are still excluded', async () => {
		const bucket = new FileBucket(scope, 'scan-v4', { versioned: true });
		await bucket.put('doc.txt', 'v1');
		await bucket.put('doc.txt', 'v2');

		const files: string[] = [];
		for await (const f of bucket.scan()) files.push(f.path);

		assert.deepStrictEqual(files, ['doc.txt']);
	});
});

describe('scan: user files with .__meta__.json in name', () => {
	test('file named "data.__meta__.json" is listed', async () => {
		const bucket = new FileBucket(scope, 'scan-m1');
		await bucket.put('data.__meta__.json', '{"user": "file"}');
		await bucket.put('normal.txt', 'data');

		const files: string[] = [];
		for await (const f of bucket.scan()) files.push(f.path);

		assert.ok(
			files.includes('data.__meta__.json'),
			`scan() should include user file named "data.__meta__.json". Got: ${JSON.stringify(files)}`,
		);
	});

	test('actual sidecar metadata files are excluded', async () => {
		const bucket = new FileBucket(scope, 'scan-m4');
		await bucket.put('report.pdf', 'pdf', { contentType: 'application/pdf' });

		const files: string[] = [];
		for await (const f of bucket.scan()) files.push(f.path);

		// Only the real file, not its sidecar
		assert.deepStrictEqual(files, ['report.pdf']);
	});

	test('user file and its own sidecar coexist correctly', async () => {
		// A user file named "data.__meta__.json" is stored verbatim under the
		// content root; its metadata lives in the segregated meta root, so there
		// is no collision and scan() lists exactly the user file.
		const bucket = new FileBucket(scope, 'scan-m5');
		await bucket.put('data.__meta__.json', 'user content', { contentType: 'application/json' });

		const file = await bucket.get('data.__meta__.json');
		assert.ok(file);
		assert.strictEqual(file.body.toString(), 'user content');
		assert.strictEqual(file.contentType, 'application/json');

		const files: string[] = [];
		for await (const f of bucket.scan()) files.push(f.path);

		assert.deepStrictEqual(files, ['data.__meta__.json']);
	});
});

describe('scan: segregated on-disk layout', () => {
	test('content, meta, and versions live under separate roots', async () => {
		const bucket = new FileBucket(scope, 'scan-layout', { versioned: true });
		await bucket.put('docs/report.pdf', 'pdf', { contentType: 'application/pdf' });

		const base = `.cdk-blocks/local/data/scn-scan-layout`;
		// User content is byte-identical under content/
		assert.ok(existsSync(`${base}/content/docs/report.pdf`), 'content/ should hold the file body');
		// Metadata is segregated under meta/
		assert.ok(existsSync(`${base}/meta/docs/report.pdf.json`), 'meta/ should hold the sidecar');
		// Versions are segregated under versions/{key}/
		assert.ok(existsSync(`${base}/versions/docs/report.pdf/v1`), 'versions/ should hold version bodies');

		// scan() only ever sees the content root — exactly one user file.
		const files: string[] = [];
		for await (const f of bucket.scan()) files.push(f.path);
		assert.deepStrictEqual(files, ['docs/report.pdf']);
	});
});



// ── Directories read by a scan ──────────────────────────────────────────────

const contentDir = (id: string) => join('.cdk-blocks/local/data', `scn-${id}`, 'content');

async function scanPaths(bucket: FileBucket, options?: ScanOptions): Promise<string[]> {
	const paths: string[] = [];
	for await (const file of bucket.scan(options)) paths.push(file.path);
	return paths;
}

/** Runs `run` and returns the directories under `root` it listed, in order. */
async function directoriesRead(root: string, run: () => Promise<unknown>): Promise<string[]> {
	const spy = mock.method(fs, 'readdirSync');
	syncBuiltinESMExports();
	try {
		await run();
		return spy.mock.calls.map((call) => relative(root, String(call.arguments[0])).replaceAll('\\', '/'));
	} finally {
		spy.mock.restore();
		syncBuiltinESMExports();
	}
}

/** Writes directories `d00`, `d01`, … of 100 files each straight to `root`. */
function seedDirectories(root: string, count: number): void {
	for (let d = 0; d < count; d++) {
		mkdirSync(join(root, directoryName(d)), { recursive: true });
		for (const key of seededKeys(d, d)) writeFileSync(join(root, key), 'x');
	}
}

const directoryName = (d: number) => `d${String(d).padStart(2, '0')}`;

/** The keys of the seeded directories `first` to `last`, in scan order. */
function seededKeys(first: number, last: number): string[] {
	const keys: string[] = [];
	for (let d = first; d <= last; d++) {
		for (let f = 0; f < 100; f++) keys.push(`${directoryName(d)}/${String(f).padStart(2, '0')}.txt`);
	}
	return keys;
}

describe('scan: reads only what it needs', () => {
	for (const users of [5, 40]) {
		test(`a prefix scan enters only matching directories (${users} users)`, async () => {
			const id = `scan-prefix-${users}`;
			const bucket = new FileBucket(scope, id, { versioned: false });
			for (let u = 0; u < users; u++) await bucket.put(`u/user${u}/photos/a.txt`, 'x');
			const root = contentDir(id);

			assert.deepStrictEqual(await directoriesRead(root, () => scanPaths(bucket, { prefix: 'u/user3/' })), [
				'',
				'u',
				'u/user3',
				'u/user3/photos',
			]);
			assert.deepStrictEqual(await directoriesRead(root, () => scanPaths(bucket, { prefix: 'u/user4/ph' })), [
				'',
				'u',
				'u/user4',
				'u/user4/photos',
			]);
			assert.deepStrictEqual(await directoriesRead(root, () => scanPaths(bucket, { prefix: 'x/' })), ['']);
		});
	}

	test('a scan stopped early has read one page of 1,000 files', async () => {
		const bucket = new FileBucket(scope, 'scan-early', { versioned: false });
		const root = contentDir('scan-early');
		seedDirectories(root, 20);

		const read = await directoriesRead(root, async () => {
			for await (const _file of bucket.scan()) break;
		});

		assert.strictEqual(read.length, 11, 'the content root and the 10 directories that fill the page');
	});

	test('a directory with 200,000 files can be scanned', async () => {
		const bucket = new FileBucket(scope, 'scan-flat', { versioned: false });
		await bucket.put('flat/0', 'x');
		const [file] = readdirSync(join(contentDir('scan-flat'), 'flat'), { withFileTypes: true });
		const list = fs.readdirSync;
		const stub = mock.method(fs, 'readdirSync', (...args: Parameters<typeof list>) =>
			String(args[0]).endsWith('flat') ? new Array(200_000).fill(file) : list(...args),
		);
		syncBuiltinESMExports();
		try {
			let count = 0;
			for await (const _file of bucket.scan({ prefix: 'flat/' })) count++;
			assert.strictEqual(count, 200_000);
		} finally {
			stub.mock.restore();
			syncBuiltinESMExports();
		}
	});
});

describe('scan: prefix matching', () => {
	const keys = [
		'..a/x.txt',
		'a-1.txt',
		'a.txt',
		'a/b/c.txt',
		'a/b/d/e.txt',
		'a/bc.txt',
		'ab/x.txt',
		'caf\u00e9/\u65e5\u672c/x.txt',
		'r\u00e9.txt',
		'\uff21/x.txt',
		'\u{1f600}/x.txt',
	];
	const prefixes = [
		'',
		'a',
		'a/',
		'a/b',
		'a/b/',
		'a/b/c.txt',
		'a/b/c.txt/',
		'a/b/d/e',
		'ab/',
		'A/',
		'none/',
		'..a',
		'..a/',
		'caf',
		'caf\u00e9/',
		'caf\u00e9/\u65e5',
		// The decomposed spelling is another key, as on S3.
		'cafe\u0301/',
		'r\u00e9',
		're\u0301',
		'\uff21',
		'\u{1f600}/',
		// The first half of a surrogate pair, as `'\u{1f600}'.slice(0, 1)` gives.
		'\ud83d',
	];

	test('a prefix selects the same files, in the same order, as filtering a full scan', async () => {
		const bucket = new FileBucket(scope, 'scan-match');
		for (const key of keys) await bucket.put(key, 'x');

		const all = await scanPaths(bucket);
		assert.deepStrictEqual([...all].sort(), [...keys].sort());
		for (const prefix of prefixes) {
			const expected = all.filter((path) => path.startsWith(prefix));
			assert.deepStrictEqual(await scanPaths(bucket, { prefix }), expected, `prefix ${JSON.stringify(prefix)}`);
		}
	});

	test('a `..` prefix is rejected before any directory is read', async () => {
		const bucket = new FileBucket(scope, 'scan-dots');
		await bucket.put('a/x.txt', 'x');
		for (const prefix of ['..', '../', 'a/..', 'a/../a/']) {
			const read = await directoriesRead(contentDir('scan-dots'), () =>
				assert.rejects(() => scanPaths(bucket, { prefix }), { name: 'ValidationFailed' }),
			);
			assert.deepStrictEqual(read, []);
		}
	});

	test('a symbolic link to a directory is listed, not entered', async () => {
		const bucket = new FileBucket(scope, 'scan-link', { versioned: false });
		await bucket.put('a/x.txt', 'x');
		const root = contentDir('scan-link');
		symlinkSync(resolve(root, 'a'), join(root, 'link'), LINK_TYPE);

		assert.deepStrictEqual(await scanPaths(bucket), ['a/x.txt', 'link']);
		assert.deepStrictEqual(await scanPaths(bucket, { prefix: 'link/' }), []);
	});
});

describe('scan: files changed while a scan is in progress', () => {
	test('a file uploaded after the scan started is not listed when the scan fits one page', async () => {
		const bucket = new FileBucket(scope, 'scan-add');
		await bucket.put('a/1.txt', 'x');
		await bucket.put('copies/0.txt', 'x');

		const seen: string[] = [];
		for await (const file of bucket.scan()) {
			seen.push(file.path);
			await bucket.put(`copies/${file.path}`, 'x');
		}

		assert.deepStrictEqual(seen, ['a/1.txt', 'copies/0.txt']);
	});

	test('a file deleted from a versioned bucket is not listed', async () => {
		const bucket = new FileBucket(scope, 'scan-del');
		await bucket.put('a/1.txt', 'x');
		await bucket.put('b/1.txt', 'x');

		const seen: string[] = [];
		for await (const file of bucket.scan()) {
			seen.push(file.path);
			await bucket.delete('b/1.txt');
		}

		assert.deepStrictEqual(seen, ['a/1.txt']);
	});

	test('later pages list the files present when the scan reaches them', async () => {
		const bucket = new FileBucket(scope, 'scan-later', { versioned: false });
		const root = contentDir('scan-later');
		seedDirectories(root, 14);

		const seen: string[] = [];
		for await (const file of bucket.scan()) {
			if (seen.length === 0) {
				await bucket.delete('d11/00.txt');
				await bucket.put('d12/new.txt', 'x');
				rmSync(join(root, 'd13'), { recursive: true });
			}
			seen.push(file.path);
		}

		assert.deepStrictEqual(seen, [
			...seededKeys(0, 10),
			...seededKeys(11, 11).slice(1),
			...seededKeys(12, 12),
			'd12/new.txt',
		]);
	});

	const outside = resolve('.cdk-blocks/local/data/scn-outside');
	const replacements: [string, (path: string) => void][] = [
		['a link out of the bucket', (path) => symlinkSync(join(outside, 'd00'), path, LINK_TYPE)],
		['a file', (path) => writeFileSync(path, 'x')],
		['nothing', () => {}],
	];
	for (const [replacement, replace] of replacements) {
		test(`a folder replaced by ${replacement} is not read or listed`, async () => {
			const bucket = new FileBucket(scope, 'scan-replace', { versioned: false });
			const root = contentDir('scan-replace');
			seedDirectories(root, 12);
			seedDirectories(outside, 1);

			const seen: string[] = [];
			const read = await directoriesRead(root, async () => {
				for await (const file of bucket.scan()) {
					if (seen.length === 0) {
						// d05 is in the current page; d11 has not been read yet.
						for (const name of ['d05', 'd11']) {
							rmSync(join(root, name), { recursive: true });
							replace(join(root, name));
						}
					}
					seen.push(file.path);
				}
			});

			assert.deepStrictEqual(seen, [...seededKeys(0, 4), ...seededKeys(6, 10)]);
			assert.ok(!read.includes('d11'));
		});
	}

	test('a parent folder replaced by a link out of the bucket is not followed', async () => {
		const bucket = new FileBucket(scope, 'scan-parent', { versioned: false });
		const root = contentDir('scan-parent');
		seedDirectories(join(root, 'p'), 12);
		seedDirectories(outside, 12);

		const seen: string[] = [];
		const read = await directoriesRead(root, async () => {
			for await (const file of bucket.scan()) {
				if (seen.length === 0) {
					rmSync(join(root, 'p'), { recursive: true });
					symlinkSync(outside, join(root, 'p'), LINK_TYPE);
				}
				seen.push(file.path);
			}
		});

		assert.deepStrictEqual(seen, ['p/d00/00.txt']);
		assert.ok(!read.includes('p/d10') && !read.includes('p/d11'));
	});
});
