// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/**
 * Lightweight TF-IDF (Term Frequency–Inverse Document Frequency) search engine.
 *
 * Used exclusively by the mock implementation to provide keyword-based
 * relevance scoring without external dependencies. Production uses Bedrock
 * embeddings instead.
 *
 * **Algorithm:**
 * 1. Documents are tokenized into lowercase Unicode-aware tokens.
 * 2. Term frequencies (TF) are normalized by document length.
 * 3. Inverse document frequencies (IDF) use smoothed log: `log((N+1)/(df+1)) + 1`.
 * 4. Query scores are the sum of `TF * IDF` for each query token.
 * 5. Scores are normalized to [0, 1] relative to the best match.
 *
 * @module
 */

// ── TF-IDF Engine ──────────────────────────────────────────────────────────

/**
 * Pre-computed TF-IDF index over a document corpus.
 * Created by {@link buildIndex} and queried by {@link search}.
 *
 * An inverted index: the documents that contain term `t` are
 * `postingDocs[termStarts[t]]` up to (not including) `postingDocs[termStarts[t + 1]]`,
 * and `postingCounts` holds the term's number of occurrences at the same positions.
 */
export interface TfIdfIndex {
	/** Map of term → term number, the position in `termStarts`. */
	termIds: Map<string, number>;
	/** Start of each term's postings, plus one final entry with the total number of postings. */
	termStarts: Int32Array;
	/** Document index of each posting, ascending within a term. */
	postingDocs: Int32Array;
	/** Occurrences of the term in the document of each posting. */
	postingCounts: Int32Array;
	/** Total number of tokens in each document, ordered by insertion. */
	docLengths: Int32Array;
	/** Total number of documents in the index. */
	docCount: number;
}

// Explicit CJK blocks (Hiragana/Katakana, CJK Unified Ideographs incl. Extension A,
// and compatibility ideographs) rather than one broad \u3040-\ufaff sweep, which
// would also capture unrelated ranges such as Hangul, Yi, surrogates and the
// private-use area. The range is defined once here and reused by the regexes below.
const CJK_RANGE = '\\u3040-\\u30ff\\u3400-\\u4dbf\\u4e00-\\u9fff\\uf900-\\ufaff';
// Non-global: detects CJK presence, safe to use with `.test()`.
const CJK_CHAR = new RegExp(`[${CJK_RANGE}]`, 'u');
// Replaces every non-CJK character with a space, isolating CJK runs for bigrams.
const CJK_STRIP = new RegExp(`[^${CJK_RANGE}]`, 'gu');
// Erases CJK characters from the word-token path (they are indexed as bigrams).
const CJK_ERASE = new RegExp(`[${CJK_RANGE}]`, 'gu');

// CJK languages don't use spaces between words, so whitespace splitting
// produces zero useful tokens. Bigram overlap enables approximate matching.
function extractCjkBigrams(text: string): string[] {
	const cleaned = text.replace(CJK_STRIP, ' ');
	const segments = cleaned.split(/\s+/).filter(Boolean);
	const bigrams: string[] = [];
	for (const seg of segments) {
		const chars = [...seg];
		if (chars.length === 1) {
			// A single-character CJK segment (e.g. "第") produces no bigram; index
			// the lone character as a unigram so it stays searchable. `[...seg]` is
			// surrogate-pair-safe (iterates by code point).
			bigrams.push(chars[0]);
			continue;
		}
		for (let i = 0; i < chars.length - 1; i++) {
			bigrams.push(chars[i] + chars[i + 1]);
		}
	}
	return bigrams;
}

// NFD decomposition separates combining marks from their base characters (e.g.
// "é" → "e" + accent) so `\p{Mn}` can strip them, enabling accent-insensitive
// matching ("résumé" → "resume"). The final NFC recompose isn't for the Latin
// strip — it reassembles Korean Hangul, which NFD splits into separate Jamo.
function tokenize(text: string): string[] {
	const normalized = text
		.toLowerCase()
		.normalize('NFD')
		.replace(/\p{Mn}/gu, '')
		.normalize('NFC');

	const tokens: string[] = [];

	if (CJK_CHAR.test(normalized)) {
		tokens.push(...extractCjkBigrams(normalized));
	}

	const words = normalized
		.replace(/[^\p{L}\p{N}\s]/gu, ' ')
		.replace(CJK_ERASE, ' ')
		.split(/\s+/)
		.filter((t) => t.length > 1);
	tokens.push(...words);

	return tokens;
}

/**
 * Build a TF-IDF index from a list of document texts.
 *
 * Each element in `documents` is one chunk/document to index. The returned
 * index can be passed to {@link search} for ranked retrieval.
 *
 * @param documents - Array of plain-text strings to index. Order is preserved
 *   and used as the `docIndex` in search results.
 * @returns A pre-computed TF-IDF index ready for querying.
 */
export function buildIndex(documents: string[]): TfIdfIndex {
	const docCount = documents.length;
	const termIds = new Map<string, number>();
	const docFreqs: number[] = [];
	const docLengths = new Int32Array(docCount);

	// Postings in document order: document `d` ends at `docEnds[d]`.
	const docEnds = new Int32Array(docCount);
	const terms: number[] = [];
	const counts: number[] = [];
	// Per term, the position of its most recent posting.
	const lastPosting: number[] = [];

	for (let doc = 0; doc < docCount; doc++) {
		const tokens = tokenize(documents[doc]);
		const docStart = terms.length;
		for (const token of tokens) {
			let term = termIds.get(token);
			if (term === undefined) {
				term = termIds.size;
				termIds.set(token, term);
				docFreqs.push(0);
				lastPosting.push(-1);
			}
			if (lastPosting[term] >= docStart) {
				counts[lastPosting[term]]++;
			} else {
				lastPosting[term] = terms.length;
				terms.push(term);
				counts.push(1);
				docFreqs[term]++;
			}
		}
		docLengths[doc] = tokens.length;
		docEnds[doc] = terms.length;
	}

	// Regroup the postings by term.
	const termStarts = new Int32Array(termIds.size + 1);
	for (let term = 0; term < docFreqs.length; term++) {
		termStarts[term + 1] = termStarts[term] + docFreqs[term];
	}
	const next = termStarts.slice();
	const postingDocs = new Int32Array(terms.length);
	const postingCounts = new Int32Array(terms.length);
	for (let doc = 0, i = 0; doc < docCount; doc++) {
		for (; i < docEnds[doc]; i++) {
			const position = next[terms[i]]++;
			postingDocs[position] = doc;
			postingCounts[position] = counts[i];
		}
	}

	return { termIds, termStarts, postingDocs, postingCounts, docLengths, docCount };
}

/**
 * Search the index with a natural language query and return the top-K
 * document indices ranked by relevance.
 *
 * Scores are normalized to [0, 1] where 1.0 is the best match. Documents
 * with zero overlap with the query are excluded from results.
 *
 * @param index - Pre-computed TF-IDF index from {@link buildIndex}.
 * @param query - Natural language search query string.
 * @param maxResults - Maximum number of results to return.
 * @returns Sorted array of `{ docIndex, score }` pairs, highest score first.
 *   Empty array if the query has no matching tokens or the index is empty.
 */
export function search(index: TfIdfIndex, query: string, maxResults: number): { docIndex: number; score: number }[] {
	if (index.docCount === 0) return [];

	const queryTokens = tokenize(query);
	if (queryTokens.length === 0) return [];

	const { termIds, termStarts, postingDocs, postingCounts, docLengths, docCount } = index;
	const totals = new Float64Array(docCount);
	let maxScore = 0;
	for (const token of queryTokens) {
		const term = termIds.get(token);
		if (term === undefined) continue;
		const start = termStarts[term];
		const end = termStarts[term + 1];
		// IDF: log((N + 1) / (df + 1)) + 1 (smoothed)
		const idf = Math.log((docCount + 1) / (end - start + 1)) + 1;
		for (let i = start; i < end; i++) {
			const doc = postingDocs[i];
			// Normalize TF by document length
			totals[doc] += (postingCounts[i] / docLengths[doc]) * idf;
			if (totals[doc] > maxScore) maxScore = totals[doc];
		}
	}

	// Collected in document order, which the stable sort keeps for equal scores.
	// Scores are normalized to [0, 1].
	const scores: { docIndex: number; score: number }[] = [];
	for (let docIndex = 0; docIndex < docCount; docIndex++) {
		if (totals[docIndex] > 0) scores.push({ docIndex, score: totals[docIndex] / maxScore });
	}

	scores.sort((a, b) => b.score - a.score);
	return scores.slice(0, maxResults);
}
