// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

import { z } from 'zod';

/** Schema for conversation metadata stored in a KVStore (Table 1). */
export const conversationSchema = z.object({
	userId: z.string(),
	conversationId: z.string(),
	name: z.string(),
	createdAt: z.number(),
	updatedAt: z.number(),
});

/** Schema for messages stored in a KVStore (Table 2). */
export const messageSchema = z.object({
	conversationId: z.string(),
	messageId: z.string(),
	role: z.enum(['user', 'assistant', 'tool-call', 'tool-result', 'approval', 'interrupt']),
	content: z.string(),
	contentType: z.enum(['text', 'image', 'audio', 'video', 'document']),
	userId: z.string(),
	createdAt: z.number(),
	dispatchId: z.string().optional(), // the stream()/resume() dispatch that wrote the row; absent on approval rows and on rows saved before it existed
	resumedInterruptIds: z.array(z.string()).optional(), // the interrupts that dispatch answers; empty when it is not a resume()
	metadata: z.string(), // JSON: { toolName?, toolInput?, toolOutput?, usage?, latencyMs?, error?, confirmationStatus? }
});

/** Schema for AgentStreamChunk — used by Realtime namespace validation. */
export const agentStreamChunkSchema = z.object({
	type: z.enum(['text-delta', 'tool-call', 'tool-result', 'done', 'error', 'interrupt']),
	text: z.string().optional(),
	toolName: z.string().optional(),
	input: z.any().optional(),
	error: z.string().optional(),
	errorName: z.string().optional(),
	interrupts: z.array(z.object({ id: z.string(), name: z.string(), reason: z.any().optional() })).optional(),
	dispatchId: z.string().optional(),
	resumedInterruptIds: z.array(z.string()).optional(),
	usage: z
		.object({
			inputTokens: z.number(),
			outputTokens: z.number(),
			totalTokens: z.number(),
		})
		.optional(),
});

/** Options of the conversation metadata store, shared by the runtime and the CDK entry points. */
export const conversationsTableOptions = {
	schema: conversationSchema,
	key: { partitionKey: 'userId', sortKey: 'conversationId' },
} as const;

/** Options of the message history store, shared by the runtime and the CDK entry points. */
export const messagesTableOptions = {
	schema: messageSchema,
	key: { partitionKey: 'conversationId', sortKey: 'messageId' },
} as const;

/** Lifecycle states of a headless run (see `AgentRunStatus` in types.ts). */
export const runStatusValues = ['queued', 'running', 'waiting', 'succeeded', 'failed', 'stopped', 'cancelled'] as const;

/**
 * A tool approval a waiting run asks for (see `AgentRunPendingApproval` in types.ts). `input` and
 * `reason` are JSON text, as `context` is, so any JSON value round-trips through the record.
 */
const pendingApprovalSchema = z.object({
	interruptId: z.string(),
	name: z.string(),
	tool: z.string().optional(),
	input: z.string().optional(),
	reason: z.string().optional(),
	expiresAt: z.number(),
});

/** An answer given to a run's tool approval (see `AgentRunDecision` in types.ts). */
const runDecisionSchema = z.object({
	interruptId: z.string(),
	name: z.string(),
	tool: z.string().optional(),
	approved: z.boolean(),
	response: z.string().optional(),
	userId: z.string().optional(),
	decidedAt: z.number(),
	expired: z.boolean().optional(),
});

/** Why a run ended other than by succeeding (see `AgentRunCause` in types.ts). */
export const runCauseValues = [
	'lost',
	'timeout',
	'budget',
	'model',
	'error',
	'cancelled',
	'interrupt',
	'dispatch',
	'output',
] as const;

/**
 * Schema of a headless run record, stored in the `runs` KVStore (one item per run).
 *
 * The record holds the run's state and bookkeeping only. The result (text and structured output)
 * goes to the session bucket under `resultRef`, so a large answer never hits the 400 KB item limit.
 * `context` is the JSON text of the per-call tool context, as `stream()` would put it on the wire.
 */
export const runRecordSchema = z.object({
	runId: z.string(),
	/** `SubmitOptions.owner`, or `DEFAULT_RUN_OWNER` (runs.ts) without one. Partition of the `byOwner` index. */
	owner: z.string(),
	idempotencyKey: z.string().optional(),
	sessionKey: z.string().optional(),
	input: z.string(),
	context: z.string().optional(),
	/** SHA-256 of the canonical JSON of `{ input, context }`, compared on a repeated idempotent submit. */
	payloadHash: z.string(),
	status: z.enum(runStatusValues),
	attempt: z.number().int(),
	/**
	 * Step of the current attempt: 1 for its first dispatch, one more for each dispatch that
	 * continues it after its tool approvals were answered. Absent means 1. The runner's claim is
	 * conditioned on it, so a late delivery of an earlier step never runs the next one.
	 */
	step: z.number().int().optional(),
	/** The `timeoutMinutes` the run was submitted with, which every attempt gets anew. */
	timeoutMinutes: z.number().int().optional(),
	/** When the run started waiting for its pending approvals. Set only while `waiting`. */
	waitingSince: z.number().optional(),
	/** The tool approvals the run waits for. Set only while `waiting`. */
	pendingApprovals: z.array(pendingApprovalSchema).optional(),
	/** The answers the next step resumes its turn with, set when a waiting run is queued again. */
	resumeWith: z.array(z.object({ interruptId: z.string(), response: z.string() })).optional(),
	/** Every answer given to the run's tool approvals, oldest first. */
	decisions: z.array(runDecisionSchema).optional(),
	/**
	 * Random id of the runner that claimed the current attempt. Every write of that runner is
	 * conditioned on it, so a duplicate delivery of the same dispatch can never act as the owner.
	 */
	claimId: z.string().optional(),
	/**
	 * Random id of the `submit()` call that queued the current attempt. A submit whose write landed
	 * but whose response was lost sees its own write fail on the SDK's resend; it recognizes the
	 * record by this id and still dispatches the attempt, where another caller's repeat does not.
	 */
	submitId: z.string().optional(),
	createdAt: z.number(),
	/** When the current attempt was queued: `createdAt` for attempt 1, the resubmit time for a retry. */
	queuedAt: z.number(),
	/** Time of the last write of the record, heartbeats included. */
	updatedAt: z.number(),
	startedAt: z.number().optional(),
	endedAt: z.number().optional(),
	heartbeatAt: z.number().optional(),
	deadlineAt: z.number().optional(),
	cancelRequested: z.boolean(),
	cause: z.enum(runCauseValues).optional(),
	errorName: z.string().optional(),
	error: z.string().optional(),
	retryable: z.boolean().optional(),
	resultRef: z.string().optional(),
	usage: z
		.object({
			inputTokens: z.number(),
			outputTokens: z.number(),
			totalTokens: z.number(),
		})
		.optional(),
});

/** Options of the headless run store, shared by the runtime and the CDK entry points. Created only when `AgentConfig.runs` is set. */
export const runsTableOptions = {
	schema: runRecordSchema,
	key: { partitionKey: 'runId' },
	// listRuns(): the runs of one owner in submission order.
	indexes: { byOwner: { partitionKey: 'owner', sortKey: 'createdAt' } },
} as const;
