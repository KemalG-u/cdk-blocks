// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/**
 * Caller-input checks shared by the local and the deployed Agent. Both run them
 * from `AgentBase` (`agent.ts`) at the same point, so an id is accepted or
 * refused the same way in both environments.
 */
import { AgentErrors, blocksAgentError } from './errors.js';

/**
 * The longest caller-chosen session id: the AgentCore `runtimeSessionId` limit
 * (33 to 256 characters; a shorter id is hashed to 64 characters, see
 * `toRuntimeSessionId` in `agent.aws.ts`).
 */
export const MAX_SESSION_ID_LENGTH = 256;

/** The characters Strands accepts in a session id. */
const SESSION_ID_PATTERN = /^[a-z0-9_-]+$/;

/**
 * Throws `InvalidUsage` unless `conversationId` can be used as a session id as
 * it is: 1 to {@link MAX_SESSION_ID_LENGTH} characters of `[a-z0-9_-]`.
 *
 * Only an `inferenceOnly` agent with `sessionScope: 'shared'` uses the caller's
 * `conversationId` as its session id. Every other session id is either a
 * `createConversationId()` UUID or a fixed-length hash, so it always fits.
 * Without this check, an id over 256 characters failed differently in each
 * environment: locally the turn failed with `StreamFailed: Internal error`, and
 * on AWS `stream()` rejected with AgentCore's raw `ValidationException`.
 */
export function validateSharedSessionId(conversationId: string, method: string): void {
	if (conversationId.length <= MAX_SESSION_ID_LENGTH && SESSION_ID_PATTERN.test(conversationId)) return;
	throw blocksAgentError(
		AgentErrors.InvalidUsage,
		`${method}(): with sessionScope: 'shared', the conversationId is the session id, so it must be 1 to ${MAX_SESSION_ID_LENGTH} characters of [a-z0-9_-] (got ${conversationId.length} characters). Use a shorter id, or sessionScope: 'user', which hashes the id into the session key.`,
	);
}

/** The longest free-text answer `resolveRun()` accepts, in characters. */
export const MAX_RESOLVE_RESPONSE_LENGTH = 16_384;

/** One `resolveRun()` answer, checked: the response the turn resumes with, and whether it approves. */
export interface CheckedRunResponse {
	interruptId: string;
	/** The response the turn resumes with: `'yes'` / `'no'` for `approved`, else the free text. */
	response: string;
	/** The free text, when the answer gave `response` instead of `approved`. */
	text?: string;
	/** `approved`, when the answer gave it. */
	approved?: boolean;
}

/**
 * Throws `InvalidUsage` unless `responses` is a non-empty array of answers, each
 * `{ interruptId, approved: boolean }` or `{ interruptId, response: string }` (1 to
 * {@link MAX_RESOLVE_RESPONSE_LENGTH} characters), with no interrupt id twice. Returns them with
 * `approved` turned into the response it stands for. Whether the ids are the run's pending ones is
 * checked against the record, not here.
 */
export function validateResolveResponses(
	responses: unknown,
	approve: string,
	deny: string,
	maxResponses: number,
): CheckedRunResponse[] {
	const fail = (detail: string): never => {
		throw blocksAgentError(AgentErrors.InvalidUsage, `resolveRun() ${detail}`);
	};
	if (!Array.isArray(responses) || responses.length === 0) fail('responses must be a non-empty array.');
	const list = responses as unknown[];
	if (list.length > maxResponses) fail(`responses must hold at most ${maxResponses} answers.`);
	const seen = new Set<string>();
	return list.map((entry, i) => {
		if (entry === null || typeof entry !== 'object') fail(`responses[${i}] must be an object.`);
		const { interruptId, approved, response } = entry as Record<string, unknown>;
		if (typeof interruptId !== 'string' || interruptId.length === 0)
			fail(`responses[${i}].interruptId must be a non-empty string.`);
		const id = interruptId as string;
		if (seen.has(id)) fail(`responses lists interrupt ${JSON.stringify(id)} twice.`);
		seen.add(id);
		if ((approved === undefined) === (response === undefined))
			fail(`responses[${i}] must have exactly one of approved and response.`);
		if (approved !== undefined) {
			if (typeof approved !== 'boolean') fail(`responses[${i}].approved must be a boolean.`);
			return { interruptId: id, response: approved ? approve : deny, approved: approved as boolean };
		}
		if (typeof response !== 'string' || response.length === 0 || response.length > MAX_RESOLVE_RESPONSE_LENGTH)
			fail(`responses[${i}].response must be a string of 1 to ${MAX_RESOLVE_RESPONSE_LENGTH} characters.`);
		return { interruptId: id, response: response as string, text: response as string };
	});
}
