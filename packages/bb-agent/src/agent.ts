// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

import { Scope, registerSdkIdentifiers, getSdkIdentifiers, isBlocksError, isWireSafeError } from '@aws-cdk-blocks/core';
import type { ScopeParent } from '@aws-cdk-blocks/core';
import { KVStore, KVStoreErrors } from '@aws-cdk-blocks/bb-kv-store';
import { Realtime } from '@aws-cdk-blocks/bb-realtime';
import { FileBucket } from '@aws-cdk-blocks/bb-file-bucket';
import { Logger } from '@aws-cdk-blocks/bb-logger';
import type { ChildLogger } from '@aws-cdk-blocks/bb-logger';
// Runtime values from `@strands-agents/sdk` are deferred to loadStrands(); only types
// are imported here (erased at compile time). See loadStrands() / issue #153.
import type {
	Agent as StrandsAgent,
	ConversationManagerReduceOptions,
	LocalAgent,
	Message as StrandsMessageType,
	SnapshotStorage,
} from '@strands-agents/sdk';
import type { z } from 'zod';
import { createStrandsModel, checkModelHealth } from './model-factory.js';
import {
	type messageSchema,
	type conversationSchema,
	type runRecordSchema,
	agentStreamChunkSchema,
	conversationsTableOptions,
	messagesTableOptions,
	runStatusValues,
	runsTableOptions,
} from './schemas.js';
import type {
	AgentConfig,
	AgentStreamChunk,
	AgentStreamResult,
	StreamOptions,
	Message,
	MessageMetadata,
	Conversation,
	TokenUsage,
	ConversationManagerConfig,
	ModelConfig,
	JSONValue,
	InterruptResponse,
	DefaultToolContext,
	AgentTool,
	ToolDefinition,
	ToolHandlerArgs,
	CannedToolHints,
	AgentRun,
	AgentRunCause,
	AgentRunSummary,
	ListRunsOptions,
	ListRunsResult,
	ResolveRunOptions,
	ResolveRunResponse,
	RunLookupOptions,
	SubmitOptions,
	SubmitResult,
	WaitForRunOptions,
} from './types.js';
import {
	APPROVE_RESPONSE,
	DENY_RESPONSE,
	DEFAULT_LIST_RUNS_LIMIT,
	DEFAULT_RUN_OWNER,
	DEFAULT_WAIT_POLL_SECONDS,
	DEFAULT_WAIT_TIMEOUT_SECONDS,
	FINAL_WRITE_BACKOFF_MS,
	isApproval,
	isRunId,
	MAX_APPROVAL_FIELD_BYTES,
	MAX_LIST_RUNS_LIMIT,
	MAX_PENDING_APPROVALS,
	MAX_RUN_KEY_LENGTH,
	MAX_RUN_PAYLOAD_BYTES,
	MAX_RUN_DECISIONS,
	MAX_RUN_TIMEOUT_MINUTES,
	RESERVED_OWNER_PREFIX,
	resolveRunsConfig,
	runIdFor,
	runPayloadHash,
	runAttemptSessionId,
	runResultKey,
	runSessionId,
	RUN_RETENTION_MS,
	withoutUndefined,
	type ResolvedRunsConfig,
} from './runs.js';
import {
	AgentErrors,
	agentErrorFromChunk,
	blocksAgentError,
	brandedModelUnavailableMessage,
	classifyModelAccessError,
	InterruptError,
	isModelGoneError,
	walkCauseChain,
} from './errors.js';
import {
	createUntrustedNonce,
	untrustedDataInstructions,
	wrapUntrustedToolError,
	wrapUntrustedToolOutput,
} from './untrusted.js';
import type { TurnTag } from './turn-identity.js';
import { TurnOutcomes } from './turn-outcomes.js';
import { validateResolveResponses, validateSharedSessionId } from './validation.js';
import { BB_NAME, BB_VERSION } from './version.js';
import { monotonicFactory, ulid } from 'ulid';
import { createHash, randomUUID } from 'node:crypto';

/**
 * A single agent turn to dispatch (initial message or HITL resume). Passed to
 * {@link AgentBase.dispatchTurn} — run in-process locally, or shipped to the AgentCore Runtime
 * on AWS as the `InvokeAgentRuntime` payload.
 *
 * @internal Internal turn-dispatch seam — not part of the public API. Customers use
 * `stream()` / `resume()`; this is the shape those hand to the compute layer.
 */
export interface AgentTurnPayload<TContext = DefaultToolContext> {
	/** User prompt. Empty on resume (interruptResponses drive the turn instead). */
	message: string;
	/** Conversation to persist to / restore the session from (undefined for inferenceOnly). */
	conversationId?: string;
	/** Channel id the caller chose (or the default). Chunks are published on `chunksChannel(channelId, userId)`. */
	channelId: string;
	/** Conversation owner. */
	userId: string;
	/** HITL resume: approval responses to apply instead of a new prompt. */
	interruptResponses?: Array<{ interruptId: string; response: string }>;
	/** Per-call tool context, forwarded to tool invocations. JSON-serializable. */
	context?: TContext;
	/**
	 * Unique id of this dispatch, minted by `stream()`/`resume()`. The turn records its terminal
	 * chunk under it before publishing that chunk, so `complete()` still settles when the chunk
	 * went out before its subscription existed (see turn-outcomes.ts). It is also saved on every row
	 * and published on every chunk the turn writes (see {@link TurnTag}). Absent on a payload from an
	 * older caller, in which case no outcome is recorded and nothing is tagged.
	 */
	dispatchId?: string;
	/**
	 * Set when the turn is a headless run (`submit()`): the run record to claim and report to. Such
	 * a turn publishes nothing to Realtime and persists no conversation messages; its outcome goes
	 * to the run record and the session bucket. `channelId` and `userId` are placeholders then.
	 */
	run?: RunDispatch;
}

/**
 * Which run, attempt and step a run's turn payload is for. `step` is 1 (or absent) for an attempt's
 * first dispatch, and one more for each dispatch that continues it after its approvals were
 * answered; that dispatch resumes the turn with the answers stored on the record (`resumeWith`).
 */
interface RunDispatch {
	runId: string;
	attempt: number;
	step?: number;
}

/**
 * What every chunk and history row of the turn carries (see {@link TurnTag}). Taken from the payload
 * alone, so a turn that fails before its session is restored tags its error the same way.
 */
function turnTag({
	dispatchId,
	interruptResponses,
}: Pick<AgentTurnPayload, 'dispatchId' | 'interruptResponses'>): TurnTag {
	if (!dispatchId) return {};
	return { dispatchId, resumedInterruptIds: (interruptResponses ?? []).map((r) => r.interruptId) };
}

/**
 * Placeholder user of a run's turn payload. A run has no user: it publishes no chunks and keeps
 * no conversation, so the payload's `userId` is never used for scoping.
 */
const RUN_PRINCIPAL = 'bb-agent.run';

/** A run record as stored in the `runs` KVStore. */
type RunRecord = z.infer<typeof runRecordSchema>;

/** Final statuses: a run in one of them is never changed again. */
const TERMINAL_RUN_STATUSES: ReadonlySet<RunRecord['status']> = new Set([
	'succeeded',
	'failed',
	'stopped',
	'cancelled',
]);

/** The `runs` KVStore. */
type RunsStore = KVStore<
	z.input<typeof runRecordSchema>,
	RunRecord,
	(typeof runsTableOptions)['key'],
	(typeof runsTableOptions)['indexes']
>;

/** When a run record expires: {@link RUN_RETENTION_MS} after the run was submitted, on every write of it. */
function runExpiry(record: { createdAt: number }): Date {
	return new Date(record.createdAt + RUN_RETENTION_MS);
}

/** Throws InvalidUsage unless an optional run key (of `method`) is a string of 1 to MAX_RUN_KEY_LENGTH characters. */
function assertRunKey(name: string, value: unknown, method = 'submit'): void {
	if (value === undefined) return;
	if (typeof value !== 'string' || value.length < 1 || value.length > MAX_RUN_KEY_LENGTH) {
		throw blocksAgentError(
			AgentErrors.InvalidUsage,
			`${method}() ${name} must be a string of 1 to ${MAX_RUN_KEY_LENGTH} characters.`,
		);
	}
}

/**
 * The stored owner of `owner` (see DEFAULT_RUN_OWNER). Throws InvalidUsage for a malformed owner,
 * or one in the reserved `bb-agent.` namespace, which would name the default owner's partition.
 */
function resolveRunOwner(owner: unknown, method: string): string {
	assertRunKey('owner', owner, method);
	if (owner === undefined) return DEFAULT_RUN_OWNER;
	if ((owner as string).startsWith(RESERVED_OWNER_PREFIX)) {
		throw blocksAgentError(
			AgentErrors.InvalidUsage,
			`${method}() owner must not start with '${RESERVED_OWNER_PREFIX}': that prefix is reserved.`,
		);
	}
	return owner as string;
}

/** Parse stored JSON of a run (`what` names it in the error), or throw RunDataCorrupt. */
function parseRunJson<T>(text: string, what: string, runId: string): T {
	try {
		return JSON.parse(text) as T;
	} catch {
		throw blocksAgentError(AgentErrors.RunDataCorrupt, `The stored ${what} of run ${runId} is not valid JSON.`);
	}
}

/** How often a run state change re-reads and retries after losing a conditional write to another writer. */
const RUN_TRANSITION_ATTEMPTS = 3;

/** Result of {@link AgentBase.transitionRun}. */
interface RunTransition {
	/** The record as written, or as last read; null when there is no record. */
	record: RunRecord | null;
	/** Whether this call wrote the record. */
	written: boolean;
}

/** An approval request a turn paused on, as Strands reports it in its result. */
interface TurnInterrupt {
	id: string;
	name: string;
	reason?: unknown;
}

/** JSON text of `value` for a pending approval's field, or undefined when it is absent, not JSON, or too large. */
function approvalFieldJson(value: unknown): string | undefined {
	if (value === undefined) return undefined;
	let text: string | undefined;
	try {
		text = JSON.stringify(value);
	} catch {
		return undefined;
	}
	return text !== undefined && Buffer.byteLength(text, 'utf8') <= MAX_APPROVAL_FIELD_BYTES ? text : undefined;
}

/**
 * The record's form of a request a run's turn paused on. A `needsApproval` request (named
 * `approve:<tool>:<toolUseId>`, its reason `{ tool, input, trustable }`) keeps the tool and its
 * input; any other keeps its reason. A field too large for the record is left out.
 */
function toPendingApproval(
	interrupt: TurnInterrupt,
	expiresAt: number,
): NonNullable<RunRecord['pendingApprovals']>[number] {
	const reason = interrupt.reason;
	const approval =
		interrupt.name.startsWith('approve:') &&
		reason !== null &&
		typeof reason === 'object' &&
		typeof (reason as { tool?: unknown }).tool === 'string'
			? (reason as { tool: string; input?: unknown })
			: undefined;
	return withoutUndefined({
		interruptId: interrupt.id,
		name: interrupt.name,
		tool: approval?.tool,
		input: approval ? approvalFieldJson(approval.input) : undefined,
		reason: approval ? undefined : approvalFieldJson(reason),
		expiresAt,
	});
}

/** A run's `decisions` with `added` appended, the oldest dropped beyond {@link MAX_RUN_DECISIONS}. */
function appendDecisions(
	decisions: RunRecord['decisions'],
	added: NonNullable<RunRecord['decisions']>,
): NonNullable<RunRecord['decisions']> {
	return [...(decisions ?? []), ...added].slice(-MAX_RUN_DECISIONS);
}

/**
 * The change that queues a waiting run again as the next step of its attempt, to resume its turn
 * with `resumeWith`. Time spent waiting does not count against `timeoutMinutes`: the deadline
 * moves by it. The attempt's queue time is reset, so a step that never starts is recorded lost.
 */
function resumePatch(
	record: RunRecord,
	now: number,
	resumeWith: NonNullable<RunRecord['resumeWith']>,
	decisions: NonNullable<RunRecord['decisions']>,
): Partial<RunRecord> {
	return {
		status: 'queued',
		step: (record.step ?? 1) + 1,
		resumeWith,
		decisions,
		queuedAt: now,
		deadlineAt:
			record.deadlineAt === undefined ? undefined : record.deadlineAt + (now - (record.waitingSince ?? now)),
		pendingApprovals: undefined,
		waitingSince: undefined,
	};
}

/** Token usage of two parts of one run, added up. */
function addUsage(a: TokenUsage | undefined, b: TokenUsage): TokenUsage {
	if (!a) return b;
	return {
		inputTokens: a.inputTokens + b.inputTokens,
		outputTokens: a.outputTokens + b.outputTokens,
		totalTokens: a.totalTokens + b.totalTokens,
	};
}

/**
 * How a turn ended, returned by runAgent. A streamed turn has already published its terminal chunk;
 * a run turn reports the outcome to its run record instead (see executeRun).
 */
type TurnOutcome =
	| { kind: 'done'; text: string; usage?: TokenUsage; structuredOutput?: unknown }
	| { kind: 'interrupt'; text: string; usage?: TokenUsage; interrupts: TurnInterrupt[] }
	| { kind: 'capped'; text: string; usage?: TokenUsage; reason: string }
	| { kind: 'cancelled'; text: string; usage?: TokenUsage };

/** What runAgent needs to run a headless run's turn instead of a streamed one. */
interface RunTurnOptions {
	/** Strands session of the run's `sessionKey`; none means an empty, unsaved session. */
	sessionId?: string;
	/** Aborted on cancel, timeout or a lost record; the turn then ends with stopReason 'cancelled'. */
	signal: AbortSignal;
	/** `AgentConfig.runs.outputSchema`, passed to Strands for this invocation only. */
	structuredOutputSchema?: z.ZodType;
	/**
	 * Called at every step boundary of the loop (before each model call, before and after each tool
	 * call). It reads the run record at most every {@link RUN_CANCEL_CHECK_MS} and aborts `signal`
	 * when the run was cancelled (see executeRun). Resolves to why the turn stops once `signal` is
	 * aborted (for any cause: cancel, timeout or a lost record), otherwise to undefined.
	 */
	checkCancel?: () => Promise<string | undefined>;
}

/**
 * Least time between two reads of the run record by a run's step-boundary cancel check. Bounds the
 * reads of a turn with many fast steps to about one per second, while a cancel from another process
 * still lands within about a second of a step boundary (a cancel in the same process lands at once,
 * see {@link localRuns}).
 */
const RUN_CANCEL_CHECK_MS = 1000;

/**
 * Runs executing in this process, by run id, with the claim they run under and how to abort them.
 * Lets cancelRun() stop a run at once when the run executes where cancelRun() is called (locally,
 * or in the same container), instead of at its next read of the record. Entries are removed when
 * the run ends.
 */
const localRuns = new Map<string, { claimId: string; abort: () => void }>();

/** Longest `error` stored for a run that `runs.checkOutput` rejected. */
const MAX_OUTPUT_ERROR_LENGTH = 500;

/**
 * Mints conversation message ids. `getConversation()` returns messages in `messageId` order, and a
 * plain `ulid()` only orders ids from different milliseconds: within one millisecond the random
 * part decides, so a turn's `tool-call` could come back before the `user` message that caused it.
 * A monotonic factory makes every id this process mints greater than the one before.
 */
const nextMessageId = monotonicFactory();

/** Key under which the per-call tool context is threaded through Strands `invocationState`. */
const TOOL_CONTEXT_KEY = '__bbAgentToolContext';

/** The `error` of a run whose approval requests expired with `runs.waitForApproval.onExpiry: 'fail'`. */
const APPROVAL_EXPIRED_ERROR = 'Approval requests expired without an answer.';

/**
 * Default runaway-protection caps applied per turn when `AgentConfig` does not
 * override them. See `AgentConfig.maxLlmCalls` / `maxToolIterations`.
 *
 * 20 is a backstop, not a tuned budget: healthy interactive turns in the agent
 * samples and in Strands' own examples settle at a handful of model/tool calls
 * (a plan step, one or two tool rounds, a final answer), so 20 leaves roughly an
 * order of magnitude of headroom before it engages, while still cutting a
 * reason->act loop off long before it becomes a noticeable Bedrock bill. Agents
 * that legitimately take more steps are expected to raise the value (or set it
 * to `false`) deliberately.
 */
const DEFAULT_MAX_LLM_CALLS = 20;
const DEFAULT_MAX_TOOL_ITERATIONS = 20;

/**
 * Reads the token usage of a running turn that none of its saved rows carries yet. runAgent sets
 * `read` once the turn has a Strands agent and clears it when a row with the usage is saved, so
 * invokeTurn can put the usage of a failed turn on its error row, and never on a second row.
 */
interface UnsavedUsage {
	read?: () => TokenUsage | undefined;
	/**
	 * The turn's final row, set until its save resolves. A save that rejects may still have written
	 * the row (e.g. a timeout), so the error row overwrites it instead of adding a second one.
	 */
	finalRow?: { messageId: string; content: string; createdAt: number; latencyMs: number };
}

/** Tokens of the model calls `agent` completed; undefined when none of them reported any. */
function reportedUsage(agent: StrandsAgent): TokenUsage | undefined {
	const { accumulatedUsage: u, latestContextSize } = agent.metrics;
	// Strands starts the totals at 0, and sets latestContextSize with the first usage it records.
	if (latestContextSize === undefined) return undefined;
	return { inputTokens: u.inputTokens, outputTokens: u.outputTokens, totalTokens: u.totalTokens };
}

/** `appState` keys holding the per-turn cap counters, so they survive `resume()`. */
const MODEL_CALL_COUNT_KEY = '__bbAgentModelCallCount';
const TOOL_CALL_COUNT_KEY = '__bbAgentToolCallCount';
const COUNTED_TOOL_USE_IDS_KEY = '__bbAgentCountedToolUseIds';
/** Id of the turn the counters belong to, so a new turn can zero them lazily. */
const TURN_ID_KEY = '__bbAgentCapTurnId';
/**
 * `appState` key holding the conversation's untrusted-output nonce. The SessionManager persists
 * it, so every turn of a conversation wraps tool output with the same nonce its system prompt names.
 */
const UNTRUSTED_NONCE_KEY = '__bbAgentUntrustedNonce';

/**
 * Interrupts whose resume() an Agent instance remembers (see AgentBase.resumedInterrupts). One
 * entry per interrupt a resume() answered in this process; the oldest goes first beyond the bound.
 */
const MAX_TRACKED_RESUMES = 1000;

/**
 * How often complete() reads a dispatch's recorded outcome: after 250 ms, then doubling up to
 * every 5 s. A live terminal chunk normally settles the wait first; the reads cover a chunk the
 * subscription missed.
 */
const OUTCOME_POLL_INITIAL_MS = 250;
const OUTCOME_POLL_MAX_MS = 5000;

/** A turn runs for at most the 8-hour AgentCore session, so no outcome is recorded later than that. */
const OUTCOME_POLL_GIVE_UP_MS = 8 * 60 * 60 * 1000;

/**
 * Validate a runaway-protection cap: a positive integer, `false` to disable, or
 * `undefined` for the default. Rejects `0`/negatives/non-integers/`NaN`, which
 * would otherwise either kill every turn or silently disable the cap.
 */
function validateCap(name: string, value: number | false | undefined): void {
	if (value === false || value === undefined) return;
	if (!Number.isInteger(value) || value < 1) {
		throw blocksAgentError(
			AgentErrors.InvalidModelConfig,
			`'${name}' must be a positive integer or false to disable the cap, got ${String(value)}.`,
		);
	}
}

/**
 * Flattens the deepest diagnostic fields out of an error's `cause` chain for structured
 * logging. An error may wrap its real cause one or more levels deep (e.g. Strands wraps a
 * raw AWS error as `SessionError('…', { cause })`), and `.cause` / `$metadata` are often
 * NON-enumerable, so a logger that serializes only the top-level `name`/`message`/`stack`
 * never records what actually failed. Walks a bounded chain and returns the deepest
 * `name` plus the AWS SDK `$metadata` (`httpStatusCode`, `requestId`) it finds — the
 * concrete shape needed to diagnose an opaque wrapped error in production.
 */
export function errorCauseShape(error: unknown): { name?: string; httpStatusCode?: number; requestId?: string } {
	const shape: { name?: string; httpStatusCode?: number; requestId?: string } = {};
	for (const current of walkCauseChain(error)) {
		// The chain ends at the first non-object level, which carries no diagnostic fields.
		if (current === null || typeof current !== 'object') break;
		if ('name' in current && typeof current.name === 'string') {
			shape.name = current.name;
		}
		if ('$metadata' in current && current.$metadata !== null && typeof current.$metadata === 'object') {
			const metadata = current.$metadata;
			if ('httpStatusCode' in metadata && typeof metadata.httpStatusCode === 'number')
				shape.httpStatusCode = metadata.httpStatusCode;
			if ('requestId' in metadata && typeof metadata.requestId === 'string') shape.requestId = metadata.requestId;
		}
	}
	return shape;
}

/**
 * Lazily import the Strands SDK runtime, caching the module after the first load.
 *
 * Importing the Agent BB must not eagerly evaluate `@strands-agents/sdk`: the
 * `aws-cdk-blocks` umbrella re-exports `Agent` statically, so a static top-level
 * import here would load Strands — and its non-optional `@modelcontextprotocol/client`
 * and `@opentelemetry/api` peers — for every app that touches the umbrella, even
 * ones that never create an agent (see issue #153). Deferring the import to first
 * agent execution keeps those packages off the load path for non-agent apps.
 *
 * A bundler still resolves this import in every app, so Strands' required peers
 * are `dependencies` of this package.
 */
let strandsModulePromise: Promise<typeof import('@strands-agents/sdk')> | undefined;
function loadStrands(): Promise<typeof import('@strands-agents/sdk')> {
	strandsModulePromise ??= import('@strands-agents/sdk').catch((err) => {
		// Don't cache a rejected import — clear the slot so a later call can retry.
		strandsModulePromise = undefined;
		return Promise.reject(err);
	});
	return strandsModulePromise;
}

/**
 * Remove every reasoning block from a conversation's messages, in place. A message left with no
 * content is removed too, as Strands' Bedrock formatter would skip it. Returns how many blocks were
 * removed. Leaving out all earlier reasoning is always valid; leaving out only some of it is not.
 */
function dropReasoningBlocks(messages: StrandsMessageType[], MessageClass: typeof StrandsMessageType): number {
	let dropped = 0;
	for (let i = messages.length - 1; i >= 0; i--) {
		const message = messages[i];
		if (!message) continue;
		const content = message.content.filter((block) => block.type !== 'reasoningBlock');
		if (content.length === message.content.length) continue;
		dropped += message.content.length - content.length;
		if (content.length === 0) messages.splice(i, 1);
		else
			messages[i] = new MessageClass({
				role: message.role,
				content,
				trackingId: message.trackingId,
				...(message.metadata && { metadata: message.metadata }),
			});
	}
	return dropped;
}

// ── Agent instance registry ──────────────────────────────────────────────────
// A module-singleton map of fullId → live Agent instance. The AgentCore Runtime
// entrypoint (agentcore-entry.ts) imports the app backend (which constructs the
// Agent, registering it here) and then looks it up by the BB_AGENT_ID the CDK
// Runtime construct injected, to drive its loop. Because it's a module singleton,
// the entrypoint and the backend MUST be co-bundled into one module graph (see
// agentcore-bundle.ts) — otherwise the Agent registers in one copy's map and the
// lookup reads another's.
const agentRegistry = new Map<string, AgentBase<any>>();

/** @internal Register a live Agent instance so the AgentCore entrypoint can find it by fullId. */
export function registerAgentInstance(fullId: string, agent: AgentBase<any>): void {
	agentRegistry.set(fullId, agent);
}

/** @internal Look up a registered Agent instance by fullId (used by the AgentCore entrypoint). */
export function getAgentInstance(fullId: string): AgentBase<any> | undefined {
	return agentRegistry.get(fullId);
}

/**
 * The per-call tool factory handed to the `tools` callback. At runtime it's an identity
 * function whose only job is to give TypeScript a single call site per tool where it can
 * infer `TParams` (hence `input`) and apply the unforgeable brand. See `ToolFactory`.
 */
const makeTool = <TContext>(tool: ToolDefinition<TContext, any>): AgentTool<TContext> => tool as AgentTool<TContext>;

/**
 * Resolve the developer's `tools` callback into a name→tool map.
 * The Record key is the canonical tool name (overrides any `name` on the definition).
 */
function resolveTools<TContext>(toolsConfig: AgentConfig<TContext>['tools']): Map<string, AgentTool<TContext>> {
	const map = new Map<string, AgentTool<TContext>>();
	if (!toolsConfig) return map;
	const record = toolsConfig(makeTool as never);
	for (const [name, def] of Object.entries(record)) {
		// Record key is the source of truth for the tool name.
		map.set(name, { ...def, name } as AgentTool<TContext>);
	}
	return map;
}

/**
 * Maps ConversationManagerConfig to Strands' ConversationManager.
 * Controls how message history is trimmed in-memory before sending to the model. Does not handle persistence.
 * @see https://strandsagents.com/docs/user-guide/concepts/agents/conversation-management/
 */
async function createConversationManager(config?: ConversationManagerConfig) {
	const {
		AfterInvocationEvent,
		ConversationManager,
		HookOrder,
		SlidingWindowConversationManager,
		SummarizingConversationManager,
	} = await loadStrands();
	if (!config || !config.strategy || config.strategy === 'sliding-window') {
		const windowSize = config?.windowSize ?? 40;
		const trimAbove = windowSize + Math.ceil(windowSize / 2);
		// Never registered with the agent: its own hook trims after every turn, which moves the start
		// of the history each time and makes every turn miss the prompt cache.
		const window = new SlidingWindowConversationManager({ windowSize });
		class BatchedSlidingWindow extends ConversationManager {
			readonly name = 'cdk-blocks:batched-sliding-window';
			reduce(options: ConversationManagerReduceOptions) {
				return window.reduce(options);
			}
			initAgent(agent: LocalAgent) {
				super.initAgent(agent);
				// SDK_FIRST: the trim must run before the session manager saves the snapshot, or it is lost.
				agent.addHook(
					AfterInvocationEvent,
					() => {
						// A turn paused on an approval ends with a user message, which resume() still needs.
						if (agent.messages.length > trimAbove && agent.messages.at(-1)?.role === 'assistant')
							window.reduce({ agent, model: agent.model });
					},
					{ order: HookOrder.SDK_FIRST },
				);
			}
		}
		return new BatchedSlidingWindow();
	}
	if (config.strategy === 'summarizing') {
		return new SummarizingConversationManager({
			summaryRatio: config.summaryRatio,
			preserveRecentMessages: config.preserveRecentMessages,
		});
	}
}

/**
 * Base class for the Agent BB. Extended by agent.mock.ts (model.local) and agent.aws.ts (model.deployed).
 *
 * Creates internal BBs depending on mode:
 * - FileBucket: session snapshot storage for Strands SessionManager (always)
 * - KVStore: frontend message history (when inferenceOnly = false)
 * - Realtime: streaming chunks to browser (always)
 *
 * The agent loop runs via {@link dispatchTurn}: in-process locally (mock), and on the
 * AgentCore Runtime on AWS (the deployed subclass overrides dispatchTurn to invoke it). The
 * AgentCore Runtime itself is provisioned by the CDK layer (index.cdk.ts → AgentCoreRuntime).
 */
// `TRunOutput` types the `output` of the runs getRun()/waitForRun()/cancelRun() return (see toAgentRun).
export class AgentBase<TContext = DefaultToolContext, TRunOutput = unknown> extends Scope {
	/** Developer-facing agent configuration. */
	private config: AgentConfig<TContext>;
	/** Tools resolved from the `tools` callback into a name→tool map (name = Record key). */
	private toolMap: Map<string, AgentTool<TContext>>;
	/** Conversation metadata table. */
	private conversations?: KVStore<
		z.input<typeof conversationSchema>,
		z.infer<typeof conversationSchema>,
		(typeof conversationsTableOptions)['key']
	>;
	/** Message history table. */
	private messages?: KVStore<
		z.input<typeof messageSchema>,
		z.infer<typeof messageSchema>,
		(typeof messagesTableOptions)['key']
	>;
	/**
	 * Headless runs: the run record table and `AgentConfig.runs` with its defaults resolved.
	 * Set only when `AgentConfig.runs` is set; one field, so neither is ever there without the other.
	 */
	private runs?: { store: RunsStore; config: ResolvedRunsConfig };
	/** Realtime pub/sub — streams chunks to browser. */
	private rt: InstanceType<typeof Realtime>;
	/** Which model provider to use. */
	private modelConfig: ModelConfig | ModelConfig[] | undefined;
	/** The only configured model, a Bedrock one, passed its health check and no turn has failed on it since. */
	private modelCheckPassed = false;
	/** Where to persist Strands agent state (snapshots). */
	private snapshotStorage: SnapshotStorage;
	/** Internal FileBucket for session storage. */
	private sessionBucket: FileBucket;
	/** Where a turn records its terminal chunk before publishing it, for complete() (see turn-outcomes.ts). */
	private turnOutcomes: TurnOutcomes;
	/**
	 * The resume() this instance dispatched for each interrupt it answered: session and interrupt
	 * id (see {@link interruptKey}) to the resumed dispatch's id. complete() on a result that
	 * paused on an interrupt waits for that dispatch (the README's headless approval loop calls
	 * complete() again after resume()). The interrupt is what ties a resume() to the turn it
	 * continues: neither the channel, which two conversations can share, nor the order of the
	 * conversation's stream() calls does. The key holds the session id, not the conversationId: an
	 * interrupt id is only unique within its session, and on an `inferenceOnly` agent two users can
	 * use the same conversationId for their own sessions (see {@link sessionIdFor}), so a
	 * conversation-wide key would let one user's resume() redirect another user's complete() to
	 * the outcome it recorded. Bounded by MAX_TRACKED_RESUMES.
	 */
	private resumedInterrupts = new Map<string, string>();
	/** @internal Logger for internal operations. Defaults to error-level when not provided. */
	protected log: ChildLogger;

	/**
	 * @param scope - CDK Blocks scope parent (determines resource naming and CDK discovery)
	 * @param id - unique agent ID (used in resource names, keep short for AppSync namespace limits)
	 * @param config - developer-facing agent configuration
	 * @param modelConfig - which model to use, picked by subclass (model.local or model.deployed)
	 * @param createSnapshotStorage - factory that receives the internal FileBucket and the agent's logger and returns the appropriate SnapshotStorage
	 */
	constructor(
		scope: ScopeParent,
		id: string,
		config: AgentConfig<TContext>,
		modelConfig: ModelConfig | ModelConfig[] | undefined,
		createSnapshotStorage: (bucket: FileBucket, log: ChildLogger) => SnapshotStorage,
	) {
		super(id, { parent: scope, bbName: BB_NAME, bbVersion: BB_VERSION });
		this.log = config?.logger ?? new Logger(this, 'logger', { level: 'error' });
		this.config = config;
		validateCap('maxLlmCalls', config.maxLlmCalls);
		validateCap('maxToolIterations', config.maxToolIterations);
		if (config.sessionScope !== undefined && config.sessionScope !== 'shared' && config.sessionScope !== 'user') {
			throw blocksAgentError(
				AgentErrors.InvalidModelConfig,
				`sessionScope must be 'shared' or 'user', got ${JSON.stringify(config.sessionScope)}.`,
			);
		}
		this.toolMap = resolveTools<TContext>(config.tools);
		// resume() refuses an inferenceOnly agent with sessionScope: 'shared' (its sessions have no
		// owner to approve a pending tool call), so a tool that declares an approval step could only
		// ever pause on a prompt nobody can answer. Reject that configuration up front.
		if (config.inferenceOnly && config.sessionScope === 'shared') {
			const approvalTools = [...this.toolMap.values()]
				.filter((t) => t.needsApproval || t.interrupt)
				.map((t) => t.name);
			if (approvalTools.length) {
				throw blocksAgentError(
					AgentErrors.InvalidModelConfig,
					`Tools ${approvalTools.map((n) => `'${n}'`).join(', ')} set 'needsApproval' or 'interrupt', but an inferenceOnly agent with sessionScope: 'shared' can't resume() a paused turn, so their approval prompts could never be answered. Use sessionScope: 'user' (the default) and pass the caller's userId, or enable persistence.`,
				);
			}
		}
		this.modelConfig = modelConfig;

		// IDs shortened to keep S3 bucket names within the 63-char limit
		this.sessionBucket = new FileBucket(this, 'sn');
		this.snapshotStorage = createSnapshotStorage(this.sessionBucket, this.log);
		this.turnOutcomes = new TurnOutcomes(this.sessionBucket, this.log);

		if (!config.inferenceOnly) {
			this.conversations = new KVStore(this, 'convos', conversationsTableOptions);
			this.messages = new KVStore(this, 'messages', messagesTableOptions);
		}

		// Headless runs (submit/getRun/cancelRun) are opt-in: the table exists only with `runs` set,
		// under the same id as in index.cdk.ts so both layers derive the same table name.
		if (config.runs) {
			this.runs = { store: new KVStore(this, 'runs', runsTableOptions), config: resolveRunsConfig(config.runs) };
		}

		this.rt = new Realtime(this, 'rt', {
			namespaces: {
				chunks: Realtime.namespace(agentStreamChunkSchema),
			},
		});

		const identifiers: Record<string, string> = {};
		if (this.conversations) {
			identifiers.conversationsTableName = getSdkIdentifiers(this.conversations).tableName;
		}
		if (this.messages) {
			identifiers.messagesTableName = getSdkIdentifiers(this.messages).tableName;
		}
		if (this.runs) {
			identifiers.runsTableName = getSdkIdentifiers(this.runs.store).tableName;
		}
		identifiers.sessionBucketName = getSdkIdentifiers(this.sessionBucket).bucketName;
		identifiers.realtimeWsUrl = getSdkIdentifiers(this.rt).wsUrl;
		identifiers.realtimeCallbackUrl = getSdkIdentifiers(this.rt).callbackUrl;
		registerSdkIdentifiers(this.fullId, identifiers);

		// Register this instance so the AgentCore Runtime entrypoint (agentcore-entry.ts)
		// can find it by fullId and drive its loop. Harmless in the Lambda/mock paths.
		registerAgentInstance(this.fullId, this);
	}

	/**
	 * Run one agent turn (initial message or HITL resume) and publish its chunks to Realtime.
	 *
	 * This is the single execution entry the compute layer invokes: the AgentCore Runtime
	 * entrypoint (agentcore-entry.ts) calls it as a background async task on AWS, and locally
	 * {@link dispatchTurn} calls it in-process. Errors are caught and published as an `error`
	 * chunk (not re-thrown) so the client never hangs and a non-idempotent turn isn't retried.
	 * Two cases publish no chunk and are only logged (and persisted): a turn whose channel can't
	 * be scoped to its user (stream()/resume() reject that before dispatching; the bare
	 * caller-chosen channelId may be another user's channel), and a turn whose error chunk
	 * itself fails to publish (e.g. a channel path over Realtime's size limit). A turn without a
	 * `userId` on an `inferenceOnly` agent with `sessionScope: 'user'` (the default) falls in the first case:
	 * it is refused and logged, never run in a shared `'anonymous'` scope.
	 *
	 * The `error` chunk and the persisted `metadata.error` are client-visible, so they carry the
	 * error's message only when it is a branded Building Block error (`blocksError()` /
	 * `brandBlocksError()`, or an `ApiError`), or wraps one as its `cause` (as Strands does for a
	 * provider error). Any other failure — a Bedrock, DynamoDB or S3 SDK
	 * error, whose text can name the account, role and resource ARNs — is reported as
	 * `'Internal error'`; the original is logged server-side.
	 *
	 * Every terminal chunk (`done`, `error`, `interrupt`) is recorded under `payload.dispatchId`
	 * before it is published (see {@link publishTerminal}), so `complete()` settles even when the
	 * chunk went out before its subscription existed, or failed to publish at all.
	 *
	 * @param payload - the turn to run (see {@link AgentTurnPayload}).
	 * @internal Invoked by the compute layer (agentcore-entry / dispatchTurn), not customer API.
	 */
	async invokeTurn(payload: Omit<AgentTurnPayload<TContext>, 'userId'> & { userId?: string }): Promise<void> {
		let channel: string | undefined;
		const tag = turnTag(payload);
		// A request that reaches the runtime without a userId: refused for `sessionScope: 'user'`
		// (as stream()/resume() refuse it), since 'anonymous' would put every such turn in one scope.
		const userId = payload.userId ?? 'anonymous';
		const unsavedUsage: UnsavedUsage = {};
		// A headless run has no user and no channel: it reports to its run record instead.
		if (payload.run) {
			await this.executeRun(payload.run, payload.message, payload.context);
			return;
		}
		try {
			this.assertUserIdForUserScope(payload.userId, 'invokeTurn');
			channel = this.chunksChannel(payload.channelId, userId);
			await this.runAgent(
				payload.message,
				payload.conversationId,
				channel,
				userId,
				tag,
				payload.interruptResponses,
				payload.context,
				unsavedUsage,
			);
		} catch (err) {
			const errorMessage = err instanceof Error ? err.message : String(err);
			// Same rule as core's RPC serializer: only a branded error's message is client-safe.
			// Strands can wrap a provider error and keep the original as `cause`, which drops the
			// brand from the outer error, so look down the cause chain for a branded one.
			const causeChain = walkCauseChain(err);
			const wireSafe = causeChain.find(isWireSafeError);
			let clientMessage = wireSafe ? wireSafe.message : 'Internal error';
			// Log the deepest cause's name/status/requestId alongside the message: the thrown
			// error is often an opaque wrapper (e.g. SessionError over a raw AWS error on a
			// non-enumerable .cause), so err.message alone cannot identify what actually failed.
			// Also log the deepest cause's message: a branded error keeps raw detail (e.g. a
			// canned-dictionary SyntaxError) only on its non-enumerable cause, which the logger drops.
			const deepest = causeChain[causeChain.length - 1];
			this.log.error('runAgent error', {
				error: errorMessage,
				...errorCauseShape(err),
				...(deepest !== err && deepest instanceof Error ? { cause: deepest.message } : {}),
			});
			// An account-level model-access refusal (e.g. Anthropic first-time-use not submitted, or a
			// model not entitled for the account) passes the health check and only fails at invoke. Replace
			// the raw provider message with an actionable one and tag the chunk so the client rejects with
			// ModelUnavailable rather than the generic StreamFailed. Only the composed message is published.
			// A ModelUnavailable the Agent BB raised itself (no model passed the health check) is already
			// classified and its message is composed here, so it is published as-is, minus the name prefix
			// the client adds back.
			const modelAccessMessage =
				brandedModelUnavailableMessage(err) ?? classifyModelAccessError(err, this.singleModelId());
			const errorName = modelAccessMessage ? AgentErrors.ModelUnavailable : undefined;
			if (modelAccessMessage) clientMessage = modelAccessMessage;
			// Best-effort: persist error to conversation history (don't let DB failure block error chunk)
			try {
				if (payload.conversationId && this.messages) {
					const { finalRow } = unsavedUsage;
					// Keep the answer's text, unless it is what made the final row too large to save.
					const content = finalRow && !isBlocksError(err, KVStoreErrors.ItemTooLarge) ? finalRow.content : '';
					await this.saveMessage({
						conversationId: payload.conversationId,
						messageId: finalRow?.messageId ?? nextMessageId(),
						role: 'assistant' as const,
						content,
						contentType: 'text' as const,
						userId,
						createdAt: finalRow?.createdAt ?? Date.now(),
						...tag,
						metadata: JSON.stringify({
							error: clientMessage,
							...(errorName && { errorName }),
							usage: unsavedUsage.read?.(),
							latencyMs: finalRow?.latencyMs,
						}),
					});
				}
			} catch (persistErr) {
				this.log.error('Failed to persist error to history', { error: persistErr });
			}
			// Publish error chunk so the client doesn't hang. Don't re-throw — a non-idempotent turn shouldn't be retried.
			// Without a scoped channel there is no channel of the caller's to report on: never fall back to
			// the bare, caller-chosen channelId (it may be another user's scoped channel). The publish itself
			// can fail (e.g. a channel path over Realtime's size limit); the turn runs fire-and-forget, so
			// log it rather than let it become an unhandled rejection.
			if (channel === undefined) return;
			const errorChunk: AgentStreamChunk = {
				type: 'error',
				error: clientMessage,
				...(errorName && { errorName }),
			};
			try {
				await this.publishTerminal(channel, tag, errorChunk);
			} catch (publishErr) {
				this.log.error('Failed to publish error chunk', {
					error: publishErr instanceof Error ? publishErr.message : String(publishErr),
				});
			}
		}
	}

	/**
	 * Publish a turn's terminal chunk (`done`, `error` or `interrupt`), recording it under the
	 * dispatch id first. complete() reads that record until it finds it (see waitForOutcome), so it
	 * settles even when no subscription of its own saw this publish: the chunk went out before
	 * complete() was called, before publish() could find its subscription, or after its socket
	 * dropped. Without a dispatch id (a payload from an older caller) nothing is recorded and
	 * complete() relies on the live chunk alone.
	 *
	 * The chunk carries the dispatch id (see {@link publishChunk}), so a complete() waiting for one dispatch ignores another's
	 * final chunk on the same channel. That matters because the record is readable before the
	 * publish finishes: a caller can read a paused turn's interrupt, resume, and subscribe for the
	 * resumed dispatch while the paused turn's interrupt is still on its way.
	 */
	private async publishTerminal(channel: string, tag: TurnTag, chunk: AgentStreamChunk): Promise<void> {
		if (tag.dispatchId) await this.turnOutcomes.record(tag.dispatchId, { ...chunk, ...tag });
		await this.publishChunk(channel, tag, chunk);
	}

	/**
	 * Publish one chunk of a turn. Every chunk goes through here, so each one carries the turn's tag:
	 * turns of a conversation share a channel, and a late chunk of an earlier turn must not pass for
	 * the current one's.
	 */
	private async publishChunk(channel: string, tag: TurnTag, chunk: AgentStreamChunk): Promise<void> {
		await this.rt.publish('chunks', channel, { ...chunk, ...tag });
	}

	/**
	 * The configured model id when exactly one model candidate is configured, so an error
	 * message can name it. With a fallback list the candidate that actually ran is not known
	 * here, so no id is returned rather than naming the wrong one.
	 */
	private singleModelId(): string | undefined {
		const configs = Array.isArray(this.modelConfig) ? this.modelConfig : this.modelConfig ? [this.modelConfig] : [];
		return configs.length === 1 ? configs[0]?.modelId : undefined;
	}

	/**
	 * Dispatch a turn to wherever the agent loop runs, returning promptly so `stream()`/`resume()`
	 * hand the client a `channelId` without waiting for the turn to finish.
	 *
	 * Base (local/mock): run the loop IN-PROCESS, fire-and-forget — chunks flow to the mock
	 * Realtime as the turn progresses. The deployed (AWS) subclass overrides this to invoke the
	 * AgentCore Runtime, which runs the loop as a background task and publishes to Realtime.
	 *
	 * @internal Internal compute seam (overridden by the AWS subclass); not customer API.
	 */
	protected async dispatchTurn(payload: AgentTurnPayload<TContext>): Promise<void> {
		// Reproduce the AWS wire boundary locally. On AWS, dispatchTurn JSON-serializes `context` into the
		// InvokeAgentRuntime payload and the container re-parses it (z.unknown passthrough), so a tool
		// receives a JSON-mangled context (Date→string, Set→{}, undefined dropped) — NOT the live object
		// it would get here in-process. Round-trip it so a serialization bug fails locally instead of only
		// after deploy. (A non-JSON-serializable context throws here, mirroring the AWS JSON.stringify.)
		const context =
			payload.context === undefined ? undefined : (JSON.parse(JSON.stringify(payload.context)) as TContext);
		// invokeTurn catches and publishes its own errors, so the floating promise can't reject.
		void this.invokeTurn({ ...payload, context });
	}

	/**
	 * Executes the Strands agent, publishes chunks to Realtime, persists messages to DynamoDB.
	 *
	 * Called by {@link invokeTurn} (wherever the loop runs — locally in-process, or inside the
	 * AgentCore Runtime container on AWS). Publishes each event to the Realtime `chunks` channel.
	 *
	 * Flow: invokeTurn() → runAgent() → Strands agent.stream() → publishes chunks to Realtime BB
	 *
	 * @param message - the user message that starts the turn (ignored on the resume path)
	 * @param conversationId - conversation to load/persist history for; undefined means no history and no session are kept (the turn's final chunk is still recorded, see {@link publishTerminal})
	 * @param channelId - Realtime channel the stream chunks are published to (already user-scoped by invokeTurn)
	 * @param userId - owner of the conversation, stored on every persisted message
	 * @param tag - ids written on every chunk and row of the turn; the terminal chunk is recorded under its dispatchId for complete() (see {@link publishTerminal})
	 * @param interruptResponses - approval responses when resuming a turn paused on a HITL interrupt
	 * @param context - per-call tool context, threaded to tool handlers via Strands invocationState
	 * @param unsavedUsage - lets the caller read the tokens spent so far when this throws (see {@link UnsavedUsage})
	 * @param run - set for a headless run's turn: publishes nothing, uses the run's session, cancel signal and output schema
	 * @returns how the turn ended, for a run's record (a streamed turn has published it already)
	 */
	private async runAgent(
		message: string,
		conversationId: string | undefined,
		channelId: string,
		userId: string,
		tag: TurnTag,
		interruptResponses?: Array<{ interruptId: string; response: string }>,
		context?: TContext,
		unsavedUsage: UnsavedUsage = {},
		run?: RunTurnOptions,
	): Promise<TurnOutcome> {
		const {
			InterruptResponseContent,
			ModelStreamUpdateEvent,
			BeforeModelCallEvent,
			BeforeToolCallEvent,
			AfterToolCallEvent,
			AgentResultEvent,
			StructuredOutputError,
		} = await loadStrands();
		const skipModelCheck = this.modelCheckPassed;
		const sessionId = run ? run.sessionId : conversationId ? this.sessionIdFor(conversationId, userId) : undefined;
		const strandsAgent = await this.createStrandsAgent(
			sessionId,
			context,
			skipModelCheck,
			interruptResponses !== undefined,
		);
		// A run's session can still be paused on the approvals of an earlier run with the same
		// sessionKey that ended while it waited (cancelled, or expired with onExpiry: 'fail'). Close
		// them first, before this turn's hooks exist (see closeStaleApprovals).
		if (run?.sessionId && !interruptResponses) await this.closeStaleApprovals(strandsAgent, context);
		unsavedUsage.read = () => reportedUsage(strandsAgent);
		const startTime = Date.now();
		// A headless run streams nothing: nobody subscribes to its turn, and its outcome goes to the
		// run record (see executeRun). Every chunk publish of the turn goes through these two.
		const publish = (chunk: AgentStreamChunk): Promise<void> =>
			run ? Promise.resolve() : this.publishChunk(channelId, tag, chunk);
		const terminal = (chunk: AgentStreamChunk): Promise<void> =>
			run ? Promise.resolve() : this.publishTerminal(channelId, tag, chunk);

		// Runaway-protection caps (see AgentConfig.maxLlmCalls / maxToolIterations).
		// Enforced by counting Strands' hooks and cancelling the agent once a cap is
		// exceeded — cancellation surfaces below as stopReason 'cancelled'.
		// Registered here (not in createStrandsAgent) so the `capExceeded` reason stays
		// in scope for the result handling; Strands runs multiple hooks per event, so
		// this coexists with the HITL hook.
		// The counters live in `appState`, which the SessionManager persists, so they
		// keep counting across a HITL interrupt + resume() — the cap bounds a whole
		// logical turn, not just one execution segment.
		// The reset is LAZY (inside the hooks), not done here: the SessionManager
		// restores the snapshot's appState during `stream()`, i.e. after this point, so
		// a reset written here would be overwritten by the previous turn's counts and
		// the budget would leak from turn to turn. Instead a fresh turn gets a new turn
		// id and the first hook to run notices the stored id is stale and zeroes the
		// counters; a resume passes no id, so it continues on the persisted counts.
		let capExceeded: string | undefined;
		const turnId = interruptResponses ? undefined : ulid();
		const startTurnIfNew = (): void => {
			if (!turnId || strandsAgent.appState.get(TURN_ID_KEY) === turnId) return;
			strandsAgent.appState.set(TURN_ID_KEY, turnId);
			strandsAgent.appState.set(MODEL_CALL_COUNT_KEY, 0);
			strandsAgent.appState.set(TOOL_CALL_COUNT_KEY, 0);
			strandsAgent.appState.set(COUNTED_TOOL_USE_IDS_KEY, []);
		};
		const bumpCount = (key: string): number => {
			startTurnIfNew();
			const next = (Number(strandsAgent.appState.get(key)) || 0) + 1;
			strandsAgent.appState.set(key, next);
			return next;
		};
		// A tool call paused on a HITL interrupt re-emits BeforeToolCallEvent when the
		// turn resumes, so count each toolUseId at most once — otherwise an approved
		// call would be charged twice against the cap.
		const countToolCall = (toolUseId: string): number => {
			startTurnIfNew();
			const seen = (strandsAgent.appState.get(COUNTED_TOOL_USE_IDS_KEY) as string[] | undefined) ?? [];
			if (seen.includes(toolUseId)) return Number(strandsAgent.appState.get(TOOL_CALL_COUNT_KEY)) || 0;
			strandsAgent.appState.set(COUNTED_TOOL_USE_IDS_KEY, [...seen, toolUseId]);
			return bumpCount(TOOL_CALL_COUNT_KEY);
		};
		// `false` disables a cap (→ Infinity, never trips); undefined uses the default.
		// Values are validated in the constructor (positive integer or false).
		const maxLlmConfig = this.config.maxLlmCalls ?? DEFAULT_MAX_LLM_CALLS;
		const maxToolsConfig = this.config.maxToolIterations ?? DEFAULT_MAX_TOOL_ITERATIONS;
		const maxLlm = maxLlmConfig === false ? Number.POSITIVE_INFINITY : maxLlmConfig;
		const maxTools = maxToolsConfig === false ? Number.POSITIVE_INFINITY : maxToolsConfig;
		// Both cancels pull weight: `event.cancel` skips this specific over-cap call (so
		// it never reaches the provider — same mechanism as the deny path in
		// createStrandsAgent, which uses it alone and lets the turn continue), while
		// `strandsAgent.cancel()` additionally unwinds the loop so nothing after it runs.
		strandsAgent.addHook(BeforeModelCallEvent, (event) => {
			if (bumpCount(MODEL_CALL_COUNT_KEY) > maxLlm) {
				capExceeded ??= `exceeded maxLlmCalls (${maxLlm})`;
				event.cancel = 'maxLlmCalls exceeded';
				strandsAgent.cancel();
			}
		});
		strandsAgent.addHook(BeforeToolCallEvent, (event) => {
			if (countToolCall(event.toolUse.toolUseId) > maxTools) {
				capExceeded ??= `exceeded maxToolIterations (${maxTools})`;
				event.cancel = 'maxToolIterations exceeded';
				strandsAgent.cancel();
			}
		});
		// A headless run checks for a cancel at every step boundary, not only on its heartbeat, so a
		// short run can be cancelled too. The check aborts `run.signal`; Strands then stops at its next
		// cancellation point (the model stream, or the top of the next cycle). A model call is not
		// cancelled through `event.cancel`, which Strands would turn into an assistant reply that ends
		// the turn normally. A tool call that has not started is skipped through `event.cancel`; a
		// tool call in progress still finishes.
		if (run?.checkCancel) {
			const checkCancel = run.checkCancel;
			const signal = run.signal;
			strandsAgent.addHook(BeforeModelCallEvent, async () => {
				await checkCancel();
			});
			strandsAgent.addHook(BeforeToolCallEvent, async (event) => {
				const reason = await checkCancel();
				// The real abort cause (a deadline or a lost claim aborts too), not always a cancel.
				if (signal.aborted && !event.cancel) event.cancel = reason ?? 'Run stopped';
			});
			strandsAgent.addHook(AfterToolCallEvent, async () => {
				await checkCancel();
			});
		}

		// Only persist user message on initial path (not resume)
		if (!interruptResponses && conversationId && this.messages) {
			await this.saveMessage({
				conversationId,
				messageId: nextMessageId(),
				role: 'user' as const,
				content: message,
				contentType: 'text' as const,
				userId,
				createdAt: Date.now(),
				...tag,
				metadata: '{}',
			});
		}

		let fullText = '';
		let usage: TokenUsage | undefined;
		let blockBuffer = '';
		let interrupted = false;
		let stopReason: string | undefined;
		let structuredOutput: unknown;
		let pendingInterrupts: TurnInterrupt[] = [];
		// toolUseIds of calls a hook cancelled before they ran (see the BeforeToolCallEvent branch).
		const cancelledToolUseIds = new Set<string>();
		const isBlockMode = this.config.streamingMode !== 'token';

		// Determine input: resume with responses or initial message
		const input = interruptResponses
			? interruptResponses.map(
					(r) => new InterruptResponseContent({ interruptId: r.interruptId, response: r.response }),
				)
			: message;

		this.log.info('runAgent started', { resume: !!interruptResponses, conversationId });
		// Thread the per-call context through Strands invocationState so it reaches
		// tool callbacks and the interrupt hook (see createStrandsAgent).
		const invocationState = { [TOOL_CONTEXT_KEY]: context ?? {} };
		// A run can be cancelled from outside (cancelRun, its timeout), and may ask for a structured result.
		const streamOptions = {
			invocationState,
			...(run && { cancelSignal: run.signal }),
			...(run?.structuredOutputSchema && { structuredOutputSchema: run.structuredOutputSchema }),
		};
		try {
			for await (const event of strandsAgent.stream(input, streamOptions)) {
				if (event instanceof ModelStreamUpdateEvent) {
					if (event.event.type === 'modelContentBlockDeltaEvent' && event.event.delta.type === 'textDelta') {
						fullText += event.event.delta.text;
						if (isBlockMode) {
							blockBuffer += event.event.delta.text;
						} else {
							await publish({ type: 'text-delta', text: event.event.delta.text });
						}
					} else if (isBlockMode && event.event.type === 'modelContentBlockStopEvent' && blockBuffer) {
						await publish({ type: 'text-delta', text: blockBuffer });
						blockBuffer = '';
					}
				} else if (event instanceof BeforeToolCallEvent) {
					// Strands runs every BeforeToolCallEvent hook before it yields the event here, so
					// `event.cancel` already holds the decision of the HITL hook (a denied approval) and
					// the cap hook. A cancelled call never runs: publish no tool-call chunk for it, and
					// no tool-result chunk for the cancellation result that follows. (A call that pauses
					// for approval isn't yielded at all; it is yielded once the turn resumes.)
					if (event.cancel) {
						cancelledToolUseIds.add(event.toolUse.toolUseId);
					} else {
						cancelledToolUseIds.delete(event.toolUse.toolUseId);
						await publish({ type: 'tool-call', toolName: event.toolUse.name, input: event.toolUse.input });
					}
					// History keeps the paired tool-call/tool-result rows for a cancelled call too: the
					// tool-result row records the denial for audit (see the README's HITL row sequence).
					if (conversationId && this.messages) {
						await this.saveMessage({
							conversationId,
							messageId: nextMessageId(),
							role: 'tool-call' as const,
							content: '',
							contentType: 'text' as const,
							userId,
							createdAt: Date.now(),
							...tag,
							metadata: JSON.stringify({ toolName: event.toolUse.name, toolInput: event.toolUse.input }),
						});
					}
				} else if (event instanceof AfterToolCallEvent) {
					if (!cancelledToolUseIds.has(event.toolUse.toolUseId)) {
						await publish({ type: 'tool-result', toolName: event.toolUse.name });
					}
					if (conversationId && this.messages) {
						await this.saveMessage({
							conversationId,
							messageId: nextMessageId(),
							role: 'tool-result' as const,
							content: '',
							contentType: 'text' as const,
							userId,
							createdAt: Date.now(),
							...tag,
							metadata: JSON.stringify({
								toolName: event.toolUse.name,
								toolOutput: event.result?.content,
							}),
						});
					}
				} else if (event instanceof AgentResultEvent) {
					const u = event.result.metrics?.toJSON()?.accumulatedUsage;
					if (u)
						usage = {
							inputTokens: u.inputTokens,
							outputTokens: u.outputTokens,
							totalTokens: u.totalTokens,
						};
					stopReason = event.result.stopReason;
					structuredOutput = event.result.structuredOutput;
					// Check if agent was interrupted
					if (event.result.stopReason === 'interrupt' && event.result.interrupts?.length) {
						interrupted = true;
						// Flush partial block buffer before publishing interrupt
						if (blockBuffer) {
							await publish({ type: 'text-delta', text: blockBuffer });
							blockBuffer = '';
						}
						pendingInterrupts = event.result.interrupts.map((i) => ({
							id: i.id,
							name: i.name,
							reason: i.reason,
						}));
						// Persist the interrupt (reload/audit) before its outcome can be seen: a caller that
						// resumes as soon as complete() rejects must find the row already written, or
						// getPendingInterrupts() could see the approvals without the interrupt they answer.
						if (conversationId && this.messages) {
							await this.saveMessage({
								conversationId,
								messageId: nextMessageId(),
								role: 'interrupt' as const,
								content: '',
								contentType: 'text' as const,
								userId,
								createdAt: Date.now(),
								...tag,
								metadata: JSON.stringify({ interrupts: pendingInterrupts }),
							});
						}
						// Publish interrupt chunk with pending approvals
						await terminal({
							type: 'interrupt',
							interrupts: pendingInterrupts,
						});
					}
				}
			}
		} catch (err) {
			// A run with an outputSchema ends with a forced structured-output model call. When a cap or
			// an approval request stopped the turn, that call is cancelled too and Strands throws
			// StructuredOutputError: the turn ended on the cap or paused on the approval, not on a
			// model fault, so it is reported as such below.
			const stoppedOnPurpose =
				run && (capExceeded !== undefined || interrupted) && err instanceof StructuredOutputError;
			if (!stoppedOnPurpose) {
				// The model may have been withdrawn since its check passed: check it again next turn.
				this.modelCheckPassed = false;
				// Flush partial block buffer so client gets whatever text was generated before the error
				if (blockBuffer) {
					await publish({ type: 'text-delta', text: blockBuffer });
					blockBuffer = '';
				}
				// Run the check this turn skipped, so the error does not depend on whether a pass was remembered.
				// Only for a missing model: a throttled check would report any other failure as one.
				const [config] = [this.modelConfig].flat();
				if (
					skipModelCheck &&
					config &&
					isModelGoneError(err) &&
					!(await checkModelHealth(config, this.log, this.buildUserAgentChain()))
				) {
					throw this.modelUnavailableError(err);
				}
				throw err;
			}
			this.log.info('Structured output skipped: the run was stopped first', {
				reason: capExceeded ?? 'approval requested',
			});
		}
		// Normal flush (stream completed successfully)
		if (blockBuffer) {
			await publish({ type: 'text-delta', text: blockBuffer });
		}

		const latencyMs = Date.now() - startTime;
		this.log.info('runAgent done', { textLength: fullText.length, latencyMs, interrupted });

		const saveFinalRow = async (conversationId: string, metadata: MessageMetadata): Promise<void> => {
			const row = { messageId: nextMessageId(), content: fullText, createdAt: Date.now() };
			unsavedUsage.finalRow = { ...row, latencyMs };
			await this.saveMessage({
				...row,
				conversationId,
				role: 'assistant',
				contentType: 'text',
				userId,
				...tag,
				metadata: JSON.stringify(metadata),
			});
			unsavedUsage.finalRow = undefined;
			unsavedUsage.read = undefined;
		};

		// A runaway-protection cap (maxLlmCalls / maxToolIterations) cancelled the turn.
		// Cancellation ends the stream normally (no throw, stopReason 'cancelled'), and
		// `capExceeded` is only ever set by the cap hooks above — so surface it as an
		// error chunk and skip the final persist + 'done' below.
		if (capExceeded) {
			const stoppedError = `Agent stopped: ${capExceeded}.`;
			this.log.warn('runAgent stopped by cap', {
				reason: capExceeded,
				modelCallCount: Number(strandsAgent.appState.get(MODEL_CALL_COUNT_KEY)) || 0,
				toolCallCount: Number(strandsAgent.appState.get(TOOL_CALL_COUNT_KEY)) || 0,
			});
			if (conversationId && this.messages) {
				// Record why the turn stopped, mirroring the AsyncJob error handler — a
				// reloaded conversation would otherwise just end without explanation.
				// The cancelled tool call itself stays paired: Strands still emits
				// AfterToolCallEvent for a call cancelled via `event.cancel` (carrying the
				// cancellation as the result), which the loop above persists as
				// 'tool-result', so no dangling tool_use is left behind for the next turn.
				await saveFinalRow(conversationId, { error: stoppedError, usage, latencyMs });
			}
			await terminal({ type: 'error', error: stoppedError });
			return { kind: 'capped', text: fullText, usage, reason: stoppedError };
		}

		// If interrupted, don't persist final message or publish done — agent is paused. A run's turn
		// pauses the same way: executeRun stores the requests as the run's pending approvals.
		if (interrupted) return { kind: 'interrupt', text: fullText, usage, interrupts: pendingInterrupts };

		// Only a run passes a cancel signal, so only a run's turn ends 'cancelled' without a cap: its
		// caller decides what the cancellation means (see executeRun). A streamed turn keeps the
		// earlier behavior below.
		if (run && stopReason === 'cancelled') return { kind: 'cancelled', text: fullText, usage };

		if (conversationId && this.messages) {
			await saveFinalRow(conversationId, { usage, latencyMs });
		}

		// TODO: use partial update when KVStore supports it (DynamoDB UpdateItem)
		if (conversationId && this.conversations) {
			const existing = await this.conversations.get({ userId, conversationId });
			if (existing) {
				await this.conversations.put({ userId, conversationId }, { ...existing, updatedAt: Date.now() });
			}
		}

		await terminal({ type: 'done', text: fullText, usage });
		return { kind: 'done', text: fullText, usage, structuredOutput };
	}

	/**
	 * Deny the approvals a restored run session is still paused on, so a new prompt can start a turn
	 * in it (Strands refuses a prompt while a session is paused). The denied calls get the approval
	 * hook's denial result and the model is not called: its call is cancelled, which Strands closes
	 * with an assistant message, so the history stays valid and nothing is billed.
	 */
	private async closeStaleApprovals(strandsAgent: StrandsAgent, context: TContext | undefined): Promise<void> {
		const { InterruptResponseContent, BeforeModelCallEvent } = await loadStrands();
		await strandsAgent.initialize();
		const state = strandsAgent._interruptState;
		const stale = state.activated ? state.getUnansweredInterrupts() : [];
		if (!stale.length) return;
		this.log.info('Denying approvals left open in the run session', { count: stale.length });
		const removeHook = strandsAgent.addHook(BeforeModelCallEvent, (event) => {
			event.cancel = 'The approvals of an earlier run in this session were denied.';
		});
		try {
			const responses = stale.map(
				(i) => new InterruptResponseContent({ interruptId: i.id, response: DENY_RESPONSE }),
			);
			for await (const _ of strandsAgent.stream(responses, {
				invocationState: { [TOOL_CONTEXT_KEY]: context ?? {} },
			})) {
				// Drained only: nothing of this closing turn is reported.
			}
		} finally {
			removeHook();
		}
	}

	/** No configured model can be used. `cause` is the provider error, when the model call reported it. */
	private modelUnavailableError(cause?: unknown): Error {
		const configs = Array.isArray(this.modelConfig) ? this.modelConfig : this.modelConfig ? [this.modelConfig] : [];
		const tried = configs.map((c) => `${c.provider}${c.modelId ? ` (${c.modelId})` : ''}`).join(', ');
		const err = blocksAgentError(
			AgentErrors.ModelUnavailable,
			`No model available. Tried: ${tried}. Check logs for details.`,
		);
		if (cause !== undefined)
			Object.defineProperty(err, 'cause', {
				value: cause,
				enumerable: false,
				writable: true,
				configurable: true,
			});
		return err;
	}

	private async createStrandsAgent(
		sessionId?: string,
		fallbackContext?: TContext,
		skipModelCheck = false,
		resuming = false,
	): Promise<StrandsAgent> {
		const {
			Agent: StrandsAgent,
			tool,
			SessionManager,
			BeforeInvocationEvent,
			BeforeToolCallEvent,
			InterruptError: StrandsInterruptError,
			Message: StrandsMessage,
		} = await loadStrands();
		const toolDefs = [...this.toolMap.values()];
		// Validate mutual exclusivity of needsApproval/trustable and interrupt
		for (const t of toolDefs) {
			if ((t.needsApproval !== undefined || t.trustable !== undefined) && t.interrupt) {
				throw blocksAgentError(
					AgentErrors.InvalidModelConfig,
					`Cannot specify 'needsApproval' or 'trustable' alongside 'interrupt' on tool '${t.name}'. Use 'interrupt' for custom logic, or 'needsApproval'/'trustable' for simple approval.`,
				);
			}
		}

		// Reads the per-call context threaded through invocationState, falling back to the
		// context captured at runAgent time (defensive — Strands always provides invocationState).
		const readContext = (strandsCtx: { invocationState?: Record<string, unknown> } | undefined): TContext =>
			(strandsCtx?.invocationState?.[TOOL_CONTEXT_KEY] as TContext) ?? fallbackContext ?? ({} as TContext);

		// Tools flagged `untrustedOutput` return text the developer doesn't control (e.g.
		// knowledge-base chunks). Their results are wrapped in a delimiter carrying a per-session
		// nonce, and the system prompt tells the model that content is data, never instructions.
		// The nonce lives in the agent's appState, which the SessionManager persists: it is created on
		// a conversation's first turn and reused after, so the prompt stays byte-identical across turns
		// (the prompt cache keeps hitting) and always names the nonce the output is wrapped with. An
		// agent without a session (inference-only) starts with empty appState, so it gets a fresh one.
		// Read it only once the session is restored (from a hook or a tool callback, never here).
		const hasUntrustedTools = toolDefs.some((t) => t.untrustedOutput);
		const untrustedNonceOf = (state: StrandsAgent['appState']): string => {
			const stored = state.get(UNTRUSTED_NONCE_KEY);
			if (typeof stored === 'string' && /^[0-9a-f]{18}$/.test(stored)) return stored;
			const nonce = createUntrustedNonce();
			state.set(UNTRUSTED_NONCE_KEY, nonce);
			return nonce;
		};

		const strandsTools = toolDefs.map((t) =>
			tool({
				// `name` is always set by resolveTools() from the Record key.
				name: t.name!,
				description: t.description,
				inputSchema: t.parameters,
				callback: async (input, context) => {
					const handlerArgs: ToolHandlerArgs<any, TContext> = {
						input,
						context: readContext(context),
						interrupt: (params) => context!.interrupt(params),
					};
					if (!t.untrustedOutput) return t.handler(handlerArgs);
					const untrustedNonce = untrustedNonceOf(agent.appState);
					let result: JSONValue;
					try {
						result = await t.handler(handlerArgs);
					} catch (err) {
						// Strands turns a thrown error into an error tool result whose text is the
						// message, so it reaches the model too. Wrap it like a successful result. An
						// interrupt isn't a failure: rethrow it untouched so the approval flow still works.
						if (err instanceof StrandsInterruptError) throw err;
						// The model only sees the wrapped text, so record what failed here. The message can echo
						// untrusted content, so only the error's shape (name, AWS status, request id) is logged.
						this.log.warn('Untrusted tool failed', { tool: t.name, ...errorCauseShape(err) });
						throw wrapUntrustedToolError(t.name!, err, untrustedNonce);
					}
					return wrapUntrustedToolOutput(t.name!, result, untrustedNonce);
				},
			}),
		);

		// Collect local-dev hints for the canned provider (Strands strips these fields from
		// tools, so plumb them explicitly). Built only when a tool declares one — otherwise
		// undefined, so real providers and the common no-hint case carry zero overhead.
		let cannedHints: Map<string, CannedToolHints> | undefined;
		for (const t of toolDefs) {
			if (t.cannedExamples || t.cannedTriggers) {
				cannedHints ??= new Map();
				cannedHints.set(t.name!, { examples: t.cannedExamples, triggers: t.cannedTriggers });
			}
		}

		const configs = Array.isArray(this.modelConfig) ? this.modelConfig : this.modelConfig ? [this.modelConfig] : [];
		let resolvedConfig: ModelConfig | undefined;
		for (const config of configs) {
			if (skipModelCheck || (await checkModelHealth(config, this.log, this.buildUserAgentChain()))) {
				// With a fallback list, a remembered pass would fail the turn on a withdrawn model instead of falling back.
				// A turn that skipped the check must not write: another turn may have failed since it started.
				if (!skipModelCheck) this.modelCheckPassed = configs.length === 1 && config.provider === 'bedrock';
				resolvedConfig = config;
				break;
			}
		}
		if (!resolvedConfig && configs.length > 0) throw this.modelUnavailableError();
		const model = await createStrandsModel(resolvedConfig, this.log, cannedHints, this.buildUserAgentChain());

		// SessionManager restores/saves agent state across invocations.
		// undefined when no conversationId (inference-only calls — no state to persist).
		// The session id is the conversationId, or an owner-scoped key (see sessionIdFor).
		const sessionManager = sessionId
			? new SessionManager({ sessionId, storage: { snapshot: this.snapshotStorage } })
			: undefined;

		const agent = new StrandsAgent({
			model,
			// Forward the optional agent identity from AgentConfig. Strands' Agent
			// supports name/description (e.g. for multi-agent routing and tracing);
			// previously these AgentConfig fields were accepted but never passed
			// through, so they silently had no effect. Spread conditionally so we
			// don't override Strands defaults with `undefined` when unset.
			...(this.config.name !== undefined && { name: this.config.name }),
			...(this.config.description !== undefined && { description: this.config.description }),
			// Final for the turn only once the session is restored: see the BeforeInvocationEvent hook below.
			systemPrompt: this.config.systemPrompt,
			tools: strandsTools,
			conversationManager: await createConversationManager(this.config.conversation),
			sessionManager,
			printer: false, //disable Strands automatic printing
		});

		// The configured system prompt applies to every new turn. Strands' `session` snapshot preset includes
		// `systemPrompt`, and the SessionManager restores it when the agent initializes, which would
		// keep a conversation on the prompt of its first turn forever, even after the app changes it.
		// BeforeInvocationEvent fires after that restore and before the first model call of every
		// invocation, so the prompt set here is the one the model gets and the next snapshot stores.
		// A resume continues a turn that paused on a tool call. The model has to get that call back
		// with the reasoning that led to it, and that reasoning is tied to the prompt the turn started
		// with, so the turn finishes on the restored prompt and the next one picks up the change.
		if (!resuming)
			agent.addHook(BeforeInvocationEvent, (event) => {
				const target = event.agent;
				const systemPrompt = hasUntrustedTools
					? this.config.systemPrompt + untrustedDataInstructions(untrustedNonceOf(target.appState))
					: this.config.systemPrompt;
				if (target.systemPrompt === systemPrompt) return;
				// On models that keep earlier thinking (some Bedrock models think by default), a
				// reasoning block is tied to the system prompt it was produced under: sending it back with
				// a different prompt can make the request fail. Leave out the reasoning made under the old
				// prompt. This runs only on the turn the prompt changes; after it the prompt is stable again.
				const dropped = dropReasoningBlocks(target.messages, StrandsMessage);
				if (dropped > 0) this.log.info('System prompt changed; dropped earlier reasoning blocks', { dropped });
				target.systemPrompt = systemPrompt;
			});

		// Register interrupt hook for HITL — checks needsApproval or custom interrupt function before execution
		const toolConfigs = this.toolMap;
		agent.addHook(BeforeToolCallEvent, (event) => {
			const toolDef = toolConfigs.get(event.toolUse.name);
			// A tool that is no longer configured (for example, removed by a deploy while a run waited
			// for its approval) asks for nothing: Strands answers the call with a tool-not-found error,
			// so it never runs, whatever the approval said.
			if (!toolDef) return;

			// Custom interrupt function — developer has full control
			if (toolDef.interrupt) {
				toolDef.interrupt({
					input: event.toolUse.input,
					context: readContext(event),
					interrupt: (params) => event.interrupt(params),
				});
				return;
			}

			// Built-in approval check
			const needsApproval = toolDef.needsApproval ?? false;
			if (!needsApproval) return;
			if (toolDef.trustable && event.agent.appState.get(`trusted:${event.toolUse.name}`)) return;
			this.log.info('Tool approval required, interrupting', {
				tool: event.toolUse.name,
				trustable: !!toolDef.trustable,
			});
			const response = event.interrupt({
				name: `approve:${event.toolUse.name}:${event.toolUse.toolUseId}`,
				reason: { tool: event.toolUse.name, input: event.toolUse.input, trustable: !!toolDef.trustable },
			});

			if (response === 'trust') {
				event.agent.appState.set(`trusted:${event.toolUse.name}`, true);
				this.log.info('Tool trusted for session', { tool: event.toolUse.name });
			} else if (response !== 'yes') {
				event.cancel = `User denied permission to run ${event.toolUse.name}`;
				this.log.info('Tool denied by user', { tool: event.toolUse.name });
			}
		});

		return agent;
	}

	/**
	 * Submit a message to the agent. Returns immediately with a channelId.
	 *
	 * Flow: stream() → dispatchTurn() → returns { channelId, dispatchId }
	 * dispatchTurn runs the loop where the compute lives (in-process locally; on the AgentCore
	 * Runtime on AWS) and publishes chunks to Realtime on the returned channelId.
	 *
	 * Subscribe to chunks via result.channel, or await result.complete() for the final response.
	 *
	 * Errors surface on two paths. Once the turn is dispatched, loop failures arrive as an `error`
	 * chunk on the channel (and reject `complete()`). A failure to *dispatch* the turn — e.g. on AWS
	 * when the AgentCore Runtime can't be invoked (unresolved runtime ARN, or an `InvokeAgentRuntime`
	 * error) — rejects this `stream()` call itself rather than reaching the channel. Always `await`
	 * `stream()` so a dispatch failure isn't lost.
	 *
	 * On AWS, `stream()` rejects with `StreamFailed` when the runtime doesn't acknowledge the turn within
	 * 150 seconds, when the request fails before it does, or on a 408 or 5xx answer. The outcome is then
	 * unknown: the turn may already be running, so sending it again can run it twice. The limit covers the
	 * wait for the runtime's answer to the request, not the time the AWS SDK needs to get credentials.
	 *
	 * The `error` chunk (and the `StreamFailed` error `complete()` rejects with) carries the message
	 * of a branded Building Block error, or `'Internal error'` for any other failure, so raw
	 * Bedrock/AWS SDK text never reaches the client. The original error is logged server-side.
	 *
	 * `complete()` doesn't have to be called before the turn ends. The turn records its final chunk
	 * before publishing it, and `complete()` reads that record as well as listening on the channel,
	 * so it settles even when the chunk went out before `complete()` was called or while its
	 * subscription wasn't in place. On AWS the record can be read for a day; locally it stays in
	 * `.cdk-blocks/local/data`. If recording fails, `complete()` relies on the live chunk alone. It waits with no
	 * timeout, since a turn can run for hours: bound it yourself where a deadline applies, e.g.
	 * inside an API method (API Gateway ends a request after about 29 seconds). After an
	 * `InterruptError`, calling `complete()` again waits for the turn that resumes this one.
	 *
	 * @throws ConversationNotFound when `options.conversationId` was not created by
	 *   createConversationId(options.userId) (a missing and a foreign conversation look the same).
	 *   Checked before anything is persisted or dispatched. Not checked for `inferenceOnly` agents.
	 * @throws PersistenceRequired when persistence is enabled and `options.userId` is missing.
	 * @throws InvalidUsage when `options.userId` can't be encoded into a channel key (an unpaired surrogate),
	 *   or when the channelId and userId don't form a valid Realtime channel name (e.g. `a//b`, or a userId of `..`).
	 * @throws InvalidUsage when the agent is `inferenceOnly` with `sessionScope: 'user'` (the default) and
	 *   `options.userId` is missing.
	 * @throws InvalidModelConfig when the agent declares a `toolContextSchema` and `options.context` doesn't match it.
	 * @throws InvalidUsage when the agent is `inferenceOnly` with `sessionScope: 'shared'` and `options.conversationId`
	 *   isn't 1 to 256 characters of `[a-z0-9_-]`: that mode uses the conversationId itself as the session id.
	 *   Checked before anything is dispatched.
	 */
	async stream(message: string, options?: StreamOptions<TContext>): Promise<AgentStreamResult> {
		const conversationId = options?.conversationId;
		const channelId = options?.channelId || conversationId || crypto.randomUUID();
		if (!options?.userId && !this.config.inferenceOnly)
			throw blocksAgentError(
				AgentErrors.PersistenceRequired,
				'userId is required when persistence is enabled. Pass it via options.userId.',
			);
		this.assertUserIdForUserScope(options?.userId, 'stream');
		// sessionScope: 'shared' uses the caller's conversationId as the session id as it is.
		if (conversationId && this.config.inferenceOnly && !this.scopesSessionsToUser)
			validateSharedSessionId(conversationId, 'stream');
		const userId = options?.userId ?? 'anonymous';
		const rtChannel = this.chunksChannel(channelId, userId);
		if (conversationId) await this.assertOwnsConversation(conversationId, userId);
		const context = this.resolveContext(options?.context);
		const dispatchId = crypto.randomUUID();
		await this.dispatchTurn({ message, conversationId, channelId, userId, context, dispatchId });
		// Only a turn with a conversation has a session, which is what can pause and be resumed.
		const sessionId = conversationId ? this.sessionIdFor(conversationId, userId) : undefined;
		// Exact scope: the handle may reach the client, and must not open sub-channels of this one.
		const channel = this.rt.getChannel('chunks', rtChannel, { scope: 'exact' });
		// Most callers never await `channel`; don't let a rejection go unhandled.
		channel.catch(() => {});
		// The wait complete() returned last, shared by repeated and concurrent calls: still pending, or
		// settled for good on done or error.
		let waiting: Promise<AgentStreamChunk> | undefined;
		// Set while the last wait ended on an interrupt this process hadn't resumed: the dispatch that
		// paused and the error it reported. The next complete() waits for the turn that resumes it.
		let paused: { dispatchId: string; error: InterruptError } | undefined;
		// The outcome of `target`. An interrupt this process already resumed isn't the outcome: the
		// wait goes on to the resumed dispatch (never back to `target` itself, should that dispatch
		// report the interrupt it answered once more).
		const wait = (target: string, nextDispatch = false): Promise<AgentStreamChunk> =>
			this.waitForOutcome(rtChannel, target, nextDispatch).catch((err: unknown) => {
				if (!(err instanceof InterruptError)) throw err;
				const resumedId = this.resumedDispatch(sessionId, err);
				if (resumedId && resumedId !== target) return wait(resumedId);
				paused = { dispatchId: target, error: err };
				throw err;
			});
		return {
			channelId,
			dispatchId,
			/** Realtime channel handle — subscribe to streaming chunks or return to client as Transferable. */
			channel,
			/**
			 * Wait for the complete response (server-side). Resolves on done, rejects on error.
			 *
			 * Rejects with InterruptError on an interrupt; called again after that, it waits for the turn
			 * that resumes this one. After done or error, calling it again returns the same outcome.
			 */
			complete: () => {
				if (paused) {
					const { dispatchId: pausedId, error } = paused;
					paused = undefined;
					// Resumed by this process: its dispatch id is known, so its record can be read. Otherwise
					// the resume() comes from another process: take the next dispatch to end on the channel.
					const resumedId = this.resumedDispatch(sessionId, error);
					waiting = resumedId && resumedId !== pausedId ? wait(resumedId) : wait(pausedId, true);
				}
				waiting ??= wait(dispatchId);
				return waiting;
			},
			toJSON() {
				return { channelId, channel: null, dispatchId };
			},
		};
	}

	/**
	 * Settle with the terminal chunk of dispatch `dispatchId`: resolve on `done`, reject on `error`
	 * (StreamFailed unless the server classified it) or `interrupt` (InterruptError).
	 *
	 * The outcome the turn recorded (see {@link publishTerminal}) is the source of truth: it is read
	 * at once, which settles a turn that already ended, and then every OUTCOME_POLL_INITIAL_MS to
	 * OUTCOME_POLL_MAX_MS. The Realtime subscription only makes the common case faster, and delivers
	 * the outcome of a turn that recorded none (an older agent runtime, a failed write). So the wait
	 * doesn't depend on when the subscription became visible to publish(), on its credentials, or on
	 * its socket staying open. No timeout: a turn can legitimately run for hours.
	 *
	 * A live terminal chunk stamped with another dispatch's id (see publishTerminal) is ignored. One
	 * without an id, published by an agent runtime that predates the stamp (e.g. mid-deploy), is
	 * accepted as before, since it can't be attributed.
	 *
	 * With `nextDispatch`, `dispatchId` is a dispatch that already paused, and the wait is for the
	 * dispatch that ends next on the channel: a resume() another process dispatched, whose id isn't
	 * known here. No record can be read for it, so only a live chunk settles this wait, as before
	 * outcomes were recorded.
	 */
	private waitForOutcome(rtChannel: string, dispatchId: string, nextDispatch = false): Promise<AgentStreamChunk> {
		return new Promise<AgentStreamChunk>((resolve, reject) => {
			let settled = false;
			let unsubscribe = (): void => {};
			let timer: NodeJS.Timeout | undefined;
			const settle = (chunk: AgentStreamChunk): void => {
				if (settled || (chunk.type !== 'done' && chunk.type !== 'error' && chunk.type !== 'interrupt')) return;
				if (
					nextDispatch
						? chunk.dispatchId === dispatchId
						: chunk.dispatchId !== undefined && chunk.dispatchId !== dispatchId
				)
					return;
				settled = true;
				unsubscribe();
				clearTimeout(timer);
				if (chunk.type === 'done') resolve(chunk);
				// StreamFailed unless the server classified the failure (e.g. ModelUnavailable).
				else if (chunk.type === 'error') reject(agentErrorFromChunk(chunk));
				else reject(new InterruptError('Agent requires approval to continue', chunk.interrupts ?? []));
			};
			unsubscribe = this.rt.subscribe('chunks', rtChannel, (data) => settle(data as AgentStreamChunk));
			if (nextDispatch) return;
			const giveUpAt = Date.now() + OUTCOME_POLL_GIVE_UP_MS;
			let readFailureLogged = false;
			const readRecorded = async (nextDelayMs: number): Promise<void> => {
				try {
					const recorded = await this.turnOutcomes.read(dispatchId);
					if (recorded) settle(recorded);
				} catch (err) {
					// The live subscription can still deliver the outcome. Logged once per wait, not per read.
					if (!readFailureLogged)
						this.log.warn('Failed to read turn outcome', {
							dispatchId,
							error: err instanceof Error ? err.message : String(err),
						});
					readFailureLogged = true;
				}
				if (settled || Date.now() >= giveUpAt) return;
				timer = setTimeout(
					() => void readRecorded(Math.min(nextDelayMs * 2, OUTCOME_POLL_MAX_MS)),
					nextDelayMs,
				);
				// Referenced on purpose: a script awaiting complete() whose subscription delivers
				// nothing has no other handle open, and must not exit before the next read.
			};
			void readRecorded(OUTCOME_POLL_INITIAL_MS);
		});
	}

	/** Key of {@link resumedInterrupts}. JSON keeps the two ids apart whatever they contain. */
	private interruptKey(sessionId: string, interruptId: string): string {
		return JSON.stringify([sessionId, interruptId]);
	}

	/** The dispatch of the resume() this process sent, in session `sessionId`, for the interrupts `paused` reports, if any. */
	private resumedDispatch(sessionId: string | undefined, paused: InterruptError): string | undefined {
		if (!sessionId) return undefined;
		for (const interrupt of paused.interrupts) {
			const resumedId = this.resumedInterrupts.get(this.interruptKey(sessionId, interrupt.id));
			if (resumedId) return resumedId;
		}
		return undefined;
	}

	/**
	 * Resume an interrupted agent with user's responses.
	 * Dispatches a new turn that loads the session and continues from the interrupt point.
	 * Chunks are published to the same channelId — use the existing subscription or call complete() again to wait for the result.
	 * `complete()` on the result of the `stream()` that paused waits for this resumed turn. Called in
	 * the process that dispatched this `resume()`, it settles even if the resumed turn has already
	 * finished; in another process it only sees a final chunk published after it was called.
	 *
	 * Like `stream()`, errors surface on two paths: loop failures arrive as an `error` chunk on the
	 * channel once the turn is dispatched, while a failure to *dispatch* (e.g. on AWS when the AgentCore
	 * Runtime can't be invoked) rejects this `resume()` call itself. Always `await` it. As for `stream()`,
	 * a `StreamFailed` rejection for a missing acknowledgement leaves the outcome unknown.
	 *
	 * @throws ConversationNotFound when `options.conversationId` does not belong to `options.userId`,
	 *   before any approval is persisted or the turn is dispatched. Not checked for `inferenceOnly` agents.
	 * @throws InterruptRequired when `responses` is empty or `options.conversationId` is missing.
	 * @throws PersistenceRequired when persistence is enabled and `options.userId` is missing.
	 * @throws InvalidUsage when `options.userId` can't be encoded into a channel key (an unpaired surrogate),
	 *   or when the channelId and userId don't form a valid Realtime channel name (e.g. `a//b`, or a userId of `..`).
	 * @throws InvalidUsage when the agent is `inferenceOnly` with `sessionScope: 'user'` (the default) and
	 *   `options.userId` is missing.
	 * @throws InvalidUsage when the agent is `inferenceOnly` with `sessionScope: 'shared'`: its sessions have no
	 *   owner, so anyone who knows the conversationId could approve the pending tool calls. Checked first,
	 *   before any approval is persisted or the turn is dispatched.
	 * @throws InvalidModelConfig when the agent declares a `toolContextSchema` and `options.context` doesn't match it.
	 */
	async resume(
		channelId: string,
		responses: Array<InterruptResponse>,
		options?: { conversationId?: string; userId?: string; context?: TContext },
	): Promise<void> {
		if (!responses.length)
			throw blocksAgentError(AgentErrors.InterruptRequired, 'resume() requires at least one interrupt response.');
		this.log.info('Resuming agent', {
			channelId,
			responseCount: responses.length,
			conversationId: options?.conversationId,
		});
		const conversationId = options?.conversationId;
		// An inferenceOnly agent with sessionScope: 'shared' keys its session by the
		// conversationId alone and has no record of who started it, so any caller who knows
		// (or picks) the id could approve, or `trust`, the pending tool calls. Refuse.
		if (this.config.inferenceOnly && !this.scopesSessionsToUser) {
			throw blocksAgentError(
				AgentErrors.InvalidUsage,
				"resume() is not available on an inferenceOnly agent with sessionScope: 'shared': its sessions have no owner, so anyone who knows the conversationId could approve the pending tool calls. Use sessionScope: 'user' (the default) and pass the caller's userId, or enable persistence.",
			);
		}
		// Resuming an interrupted agent requires restoring its paused state, which
		// only the SessionManager (keyed by conversationId) holds. Without a
		// conversationId there is no session to restore, so the resume job would run
		// with a fresh agent and the interrupt responses would have nothing to apply
		// to. Fail fast with a clear error instead of silently submitting a job that
		// can't honor the responses. An inferenceOnly agent only keeps a session for a
		// turn that passed a conversationId, so call that out explicitly: the fix is to
		// pass the same conversationId to stream() and resume().
		if (!conversationId) {
			const reason = this.config.inferenceOnly
				? 'An agent with inferenceOnly: true keeps a session only for a turn that passed a conversationId: pass the same options.conversationId to stream() and resume().'
				: 'Pass options.conversationId so the interrupted session can be restored.';
			throw blocksAgentError(
				AgentErrors.InterruptRequired,
				`resume() requires a conversationId to restore the interrupted session. ${reason}`,
			);
		}
		if (!options?.userId && !this.config.inferenceOnly)
			throw blocksAgentError(
				AgentErrors.PersistenceRequired,
				'userId is required when persistence is enabled. Pass it via options.userId.',
			);
		this.assertUserIdForUserScope(options?.userId, 'resume');
		const userId = options?.userId ?? 'anonymous';
		// Every validation and ownership check runs before any approval is persisted, so a
		// resume rejected by one of them leaves no approval behind. (A failure to dispatch,
		// after the approvals are written, still rejects this call with them in place.) Scope
		// the channel (it throws, rather than failing in the background turn, for a userId that
		// can't be scoped; see chunksChannel) and validate the tool context first: both are
		// local checks.
		const rtChannel = this.chunksChannel(channelId, userId);
		const context = this.resolveContext(options?.context);
		// A non-owner must not be able to approve (or `trust`) someone else's pending tool call.
		await this.assertOwnsConversation(conversationId, userId);
		// Persist each decision to conversation history
		if (conversationId && this.messages) {
			for (const r of responses) {
				const content =
					r.response != null ? String(r.response) : r.approved ? (r.trust ? 'trust' : 'yes') : 'no';
				await this.saveMessage({
					conversationId,
					messageId: nextMessageId(),
					role: 'approval' as const,
					content,
					contentType: 'text' as const,
					userId,
					createdAt: Date.now(),
					metadata: JSON.stringify({
						interruptId: r.interruptId,
						approved: r.approved,
						trust: r.trust ?? false,
						response: r.response,
						toolName: r.toolName,
						input: r.input,
					}),
				});
			}
		}
		// Translate to format for Strands — use response directly if provided, otherwise translate from approved/trust
		const translated = responses.map((r) => ({
			interruptId: r.interruptId,
			response: r.response != null ? String(r.response) : r.approved ? (r.trust ? 'trust' : 'yes') : 'no',
		}));
		const dispatchId = crypto.randomUUID();
		await this.dispatchTurn({
			message: '',
			conversationId,
			channelId,
			userId,
			interruptResponses: translated,
			context,
			dispatchId,
		});
		const sessionId = this.sessionIdFor(conversationId, userId);
		for (const response of responses) {
			this.resumedInterrupts.set(this.interruptKey(sessionId, response.interruptId), dispatchId);
		}
		// The Map keeps insertion order, so the bound drops the interrupts resumed longest ago.
		for (const oldest of this.resumedInterrupts.keys()) {
			if (this.resumedInterrupts.size <= MAX_TRACKED_RESUMES) break;
			this.resumedInterrupts.delete(oldest);
		}
	}

	/**
	 * The Realtime channel a turn's chunks are published on. With persistence it is
	 * scoped to the user: the default channelId is the conversation id, and a caller
	 * may pick any channelId, so an unscoped channel would let a non-owner who knows a
	 * conversation id publish onto, or subscribe to, the owner's live channel.
	 * `encodeURIComponent` keeps the user segment free of `/`, so one user's channels
	 * can never prefix-match another's. It can't encode a userId with a lone surrogate;
	 * that throws InvalidUsage, which stream()/resume() surface before persisting or
	 * dispatching. inferenceOnly agents have no owner record; with `sessionScope: 'user'` (the
	 * default) their channels are scoped the same way, and with `sessionScope: 'shared'` they
	 * keep the bare channelId.
	 *
	 * The result must also be a valid Realtime channel name (no empty, `.` or `..` segment,
	 * no leading or trailing `/`). Realtime rejects any other name on publish and getChannel(),
	 * so a channelId like `a//b` or a userId of `..` throws InvalidUsage here, before dispatch,
	 * instead of a turn whose every chunk publish fails.
	 */
	private chunksChannel(channelId: string, userId: string): string {
		let channel = channelId;
		if (this.isUserScoped) {
			let user: string;
			try {
				user = encodeURIComponent(userId);
			} catch {
				throw blocksAgentError(
					AgentErrors.InvalidUsage,
					'userId is not a well-formed string (it contains an unpaired surrogate), so its Realtime channel cannot be derived.',
				);
			}
			channel = `u/${user}/${channelId}`;
		}
		if (channel.split('/').some((segment) => segment === '' || segment === '.' || segment === '..')) {
			throw blocksAgentError(
				AgentErrors.InvalidUsage,
				'channelId and userId must form a valid Realtime channel name: no empty, "." or ".." segment, and no leading or trailing "/".',
			);
		}
		return channel;
	}

	/**
	 * Whether turns, sessions and channels are scoped to the caller's userId: always with
	 * persistence (ownership is checked against the conversation record), and for an
	 * `inferenceOnly` agent with `sessionScope: 'user'`, the default (the session key and channel
	 * carry the userId, since there is no record to check against).
	 */
	private get isUserScoped(): boolean {
		return !!this.conversations || this.scopesSessionsToUser;
	}

	/** An `inferenceOnly` agent with `sessionScope: 'user'` (the default; only `'shared'` opts out). */
	private get scopesSessionsToUser(): boolean {
		return !this.conversations && this.config.sessionScope !== 'shared';
	}

	/**
	 * The Strands session id a conversation's state is stored under. It is the bare
	 * conversationId, except for an `inferenceOnly` agent with `sessionScope: 'user'`, which
	 * has no conversation record to prove ownership: there it is a hash of the userId and
	 * the conversationId, so another user who passes the same conversationId selects a
	 * different, empty session. The hash keeps the key a fixed-length, path-safe string
	 * (`u-` + 64 hex characters) whatever the two ids contain.
	 *
	 * @internal Also used by the deployed subclass to key the AgentCore runtime session.
	 */
	protected sessionIdFor(conversationId: string, userId: string): string {
		if (!this.scopesSessionsToUser) return conversationId;
		return `u-${createHash('sha256')
			.update(JSON.stringify([userId, conversationId]))
			.digest('hex')}`;
	}

	/**
	 * Throws InvalidUsage when an `inferenceOnly` agent with `sessionScope: 'user'` (the default)
	 * is called without a userId: the default 'anonymous' would put every such caller in one
	 * shared scope. The message names the `'shared'` opt-out, since this is what an existing
	 * inferenceOnly agent hits first after upgrading.
	 */
	private assertUserIdForUserScope(userId: unknown, method: string): void {
		// Same test as requireUserId: an untyped RPC caller's `123` would otherwise get the
		// channel of '123' but the session hash of the number, a different session.
		if (this.scopesSessionsToUser && (typeof userId !== 'string' || !userId)) {
			throw blocksAgentError(
				AgentErrors.InvalidUsage,
				`${method}() requires options.userId: an inferenceOnly agent scopes its sessions and channels to the caller (sessionScope: 'user', the default). Take the userId from the authenticated session. To key sessions by the conversationId alone instead, set sessionScope: 'shared' on the agent, but only if callers can never choose the conversationId or channelId.`,
			);
		}
	}

	/**
	 * Whether `userId` owns `conversationId`. The messages table is partitioned by
	 * conversationId and snapshot storage is keyed by sessionId alone, so neither is
	 * user-scoped on its own. The conversation record IS keyed by { userId, conversationId }
	 * (written by createConversationId), so its presence is the ownership proof.
	 */
	private async ownsConversation(conversationId: string, userId: string): Promise<boolean> {
		if (!this.conversations) return false;
		// Strongly consistent: the documented flow is createConversationId() followed
		// straight away by stream(), and an eventually consistent GetItem on AWS can
		// miss the record that was just written and reject the user's first message.
		return !!(await this.conversations.get({ userId, conversationId }, { consistentRead: true }));
	}

	/**
	 * Returns `options.userId`, or throws InvalidUsage when `options` is not an object with a
	 * non-empty string `userId`. A caller on an older signature (no second argument, `{ limit }`
	 * only, or the userId as a bare string) fails loudly instead of getting an empty result on
	 * the mock and an opaque marshalling error on AWS, and can never read another user's data.
	 */
	private requireUserId(options: unknown, method: string, signature: string): string {
		const userId =
			typeof options === 'object' && options !== null ? (options as { userId?: unknown }).userId : undefined;
		if (typeof userId !== 'string' || !userId) {
			throw blocksAgentError(
				AgentErrors.InvalidUsage,
				`${method}() requires the caller's userId in an options object: ${signature}. Take it from the authenticated session.`,
			);
		}
		return userId;
	}

	/**
	 * Throws ConversationNotFound unless `userId` owns `conversationId`. A no-op for
	 * inferenceOnly agents, which keep no conversation records to check against
	 * (`sessionScope: 'user'`, the default, isolates their sessions by keying them with the
	 * userId instead; `sessionScope: 'shared'` opts out, and resume() refuses it).
	 * "Not found" covers both a missing and a foreign conversation so the error
	 * doesn't confirm that another user's conversation exists.
	 */
	private async assertOwnsConversation(conversationId: string, userId: string): Promise<void> {
		if (!this.conversations) return;
		if (!(await this.ownsConversation(conversationId, userId))) {
			throw blocksAgentError(
				AgentErrors.ConversationNotFound,
				`Conversation '${conversationId}' was not found for this user. Create it with createConversationId(userId) and pass the same userId to stream()/resume().`,
			);
		}
	}

	/**
	 * Validates the per-call tool context against `toolContextSchema` (when set) and returns it.
	 * Throws InvalidModelConfig when the schema is declared but the context is missing or invalid.
	 */
	private resolveContext(context?: TContext): TContext | undefined {
		const schema = this.config.toolContextSchema;
		if (!schema) return context;
		const result = schema.safeParse(context);
		if (!result.success) {
			throw blocksAgentError(
				AgentErrors.InvalidModelConfig,
				`Invalid tool context: ${result.error.message}. This agent declares a 'toolContextSchema', so a matching 'context' must be passed to stream()/resume().`,
			);
		}
		return result.data;
	}

	/** Generate a new conversation ID and create the conversation record. */
	async createConversationId(userId: string): Promise<string> {
		if (!this.conversations)
			throw blocksAgentError(
				AgentErrors.PersistenceRequired,
				'createConversationId() requires persistence. Set inferenceOnly: false (default).',
			);
		const conversationId = crypto.randomUUID();
		const now = Date.now();
		await this.conversations.put(
			{ userId, conversationId },
			{ name: conversationId, createdAt: now, updatedAt: now },
		);
		return conversationId;
	}

	/** Get a Realtime channel for streaming chunks. Use this to subscribe before calling stream().
	 *
	 * Owner-scoped when persistence is enabled: pass the same `userId` you pass to
	 * stream()/resume(), taken from the authenticated session. The channel only
	 * carries that user's turns, so a caller who knows another user's conversation
	 * id can't listen to it. Throws InvalidUsage without a `userId`. An `inferenceOnly`
	 * agent has no owner record, but with `sessionScope: 'user'` (the default) its channels
	 * are scoped to the `userId` like a persistent agent's, and a `userId` is required. Only
	 * with `sessionScope: 'shared'` are its channels not user-scoped and the `userId` not used.
	 *
	 * The handle's token authorizes this one channel only (Realtime's `scope: 'exact'`), not
	 * sub-channels under it, which may be another turn's or another caller's.
	 *
	 * @param options.userId - The caller's user id (the same one passed to stream()/resume()).
	 */
	async getChannel(channelId: string, options: { userId: string }) {
		if (!this.isUserScoped) return this.rt.getChannel('chunks', channelId, { scope: 'exact' });
		const userId = this.requireUserId(options, 'getChannel', 'getChannel(channelId, { userId })');
		return this.rt.getChannel('chunks', this.chunksChannel(channelId, userId), { scope: 'exact' });
	}

	/** Check if a conversation has pending (unanswered) interrupts by checking DynamoDB history.
	 *
	 * Owner-scoped: returns an empty array unless `userId` owns the conversation, so a
	 * non-owner can't read another user's pending tool calls (or their interrupt IDs).
	 * Throws InvalidUsage when `options.userId` is missing (with persistence enabled).
	 *
	 * @param options.userId - The caller's user id; the conversation must have been created by
	 *   createConversationId(userId).
	 *
	 * TODO: optimize — query in reverse with limit instead of loading all messages.
	 */
	async getPendingInterrupts(
		conversationId: string,
		options: { userId: string },
	): Promise<Array<{ id: string; name: string; reason?: any }>> {
		if (!this.messages) return [];
		const userId = this.requireUserId(
			options,
			'getPendingInterrupts',
			'getPendingInterrupts(conversationId, { userId })',
		);
		if (!(await this.ownsConversation(conversationId, userId))) return [];
		// Single pass in reverse: collect approval IDs until we hit the interrupt
		const approvedIds = new Set<string>();
		let lastInterrupt: any = null;
		for await (const { value: msg } of this.messages.query({
			where: { conversationId: { equals: conversationId } },
			order: 'desc',
		})) {
			if (msg.role === 'approval') {
				approvedIds.add(JSON.parse(msg.metadata).interruptId);
			} else if (msg.role === 'interrupt') {
				lastInterrupt = msg;
				break;
			} else if (msg.role === 'assistant') {
				return [];
			}
		}
		if (!lastInterrupt) return [];
		const interrupts: Array<{ id: string; name: string; reason?: any }> = JSON.parse(
			lastInterrupt.metadata,
		).interrupts;
		return interrupts.filter((i) => !approvedIds.has(i.id));
	}

	/** List all conversations for a user. */
	async listConversations(userId: string): Promise<Conversation[]> {
		if (!this.conversations)
			throw blocksAgentError(
				AgentErrors.PersistenceRequired,
				'listConversations() requires persistence. Set inferenceOnly: false (default).',
			);
		const result: Conversation[] = [];
		for await (const { value: item } of this.conversations.query({ where: { userId: { equals: userId } } })) {
			result.push({
				conversationId: item.conversationId,
				name: item.name,
				createdAt: item.createdAt,
				updatedAt: item.updatedAt,
			});
		}
		return result.sort((a, b) => b.updatedAt - a.updatedAt);
	}

	/** Get messages in a conversation (for frontend display).
	 * Returns the most recent messages when `limit` is specified.
	 *
	 * Owner-scoped: returns an empty array unless `userId` owns the conversation, so a
	 * caller who knows another user's conversation id can't read its history. Pass the
	 * `userId` from the authenticated session (see the "Authorization" section in the
	 * README). Throws InvalidUsage when `options.userId` is missing.
	 *
	 * @param options.userId - The caller's user id; the conversation must have been created by
	 *   createConversationId(userId).
	 * @param options.limit - Maximum number of (most recent) messages to return.
	 *   A `limit` of `0` returns an empty array, and any negative value is treated
	 *   the same as `0` (returns no messages). Omit `limit` to return all messages.
	 *   Throws InvalidUsage when `limit` is not an integer (a fraction, `NaN` or `Infinity`).
	 * TODO: support pagination
	 */
	async getConversation(id: string, options: { userId: string; limit?: number }): Promise<Message[]> {
		if (!this.messages)
			throw blocksAgentError(
				AgentErrors.PersistenceRequired,
				'getConversation() requires persistence. Set inferenceOnly: false (default).',
			);
		const userId = this.requireUserId(options, 'getConversation', 'getConversation(id, { userId, limit? })');
		// A message count has to be an integer. Without this check `1.5` capped at the first
		// count >= 1.5 (2 messages) and NaN never compared true, so the whole history came
		// back; an untyped RPC caller's string was coerced. Checked before the ownership
		// lookup so the error doesn't depend on whose conversation it is.
		if (options.limit !== undefined && !Number.isInteger(options.limit)) {
			throw blocksAgentError(
				AgentErrors.InvalidUsage,
				`getConversation() limit must be an integer, got ${String(options.limit)}. Omit limit to return all messages.`,
			);
		}
		if (!(await this.ownsConversation(id, userId))) return [];
		// A limit of 0 means "zero messages", and a negative limit is nonsensical
		// for a message count. The previous `options?.limit && ...` guard treated 0
		// (and never reached the negative case usefully) as falsy, so the cap was
		// ignored and ALL messages were returned. Treat any limit <= 0 as "return no
		// messages" so neither 0 nor a negative value is silently read as "no limit".
		if (options?.limit !== undefined && options.limit <= 0) return [];
		const result: Message[] = [];
		for await (const { value: item } of this.messages.query({
			where: { conversationId: { equals: id } },
			order: 'desc',
		})) {
			result.push({
				messageId: item.messageId,
				role: item.role,
				content: item.content,
				contentType: item.contentType,
				createdAt: item.createdAt,
				...(item.dispatchId && { dispatchId: item.dispatchId }),
				...(item.resumedInterruptIds && { resumedInterruptIds: item.resumedInterruptIds }),
				metadata: JSON.parse(item.metadata),
			});
			// Explicit undefined check so a valid positive limit caps results; 0 and
			// negatives are already handled above.
			if (options?.limit !== undefined && result.length >= options.limit) break;
		}
		return result.reverse();
	}

	/** Delete a conversation and its agent state. */
	async deleteConversation(id: string, userId: string): Promise<void> {
		if (!this.messages || !this.conversations)
			throw blocksAgentError(
				AgentErrors.PersistenceRequired,
				'deleteConversation() requires persistence. Set inferenceOnly: false (default).',
			);
		// Verify ownership before any destructive work: deleting messages and session
		// state is NOT user-scoped on its own (see ownsConversation). Without this guard,
		// a non-owner could wipe another user's message history and session state while
		// the owner's conversation record (a no-op keyed delete) survived.
		if (!(await this.ownsConversation(id, userId))) return;
		// Delete conversation record first — if it fails mid-way, orphaned messages are invisible (better than broken conversation with missing messages)
		await this.conversations.delete({ userId, conversationId: id });
		// Delete all messages in batch
		const toDelete: { conversationId: string; messageId: string }[] = [];
		for await (const { key } of this.messages.query({ where: { conversationId: { equals: id } } })) {
			toDelete.push(key);
		}
		if (toDelete.length > 0) await this.messages.deleteBatch(toDelete);
		// Delete agent session data
		await this.snapshotStorage.deleteSession({ sessionId: id });
	}

	/**
	 * Submit a headless run: one agent turn that runs without a client streaming it. Returns once
	 * the run is recorded and handed to the runtime; read its progress and result with
	 * {@link getRun}, and stop it with {@link cancelRun}. Requires `AgentConfig.runs`.
	 *
	 * The run executes where `stream()` turns execute (in-process locally, on the AgentCore Runtime on
	 * AWS), publishes no chunks and keeps no conversation history. With `options.sessionKey`, runs
	 * share one agent session; without it each run starts with an empty one. A tool that asks for
	 * approval (`needsApproval`, or a tool that calls `interrupt`) pauses the run with status
	 * `waiting` until {@link resolveRun} answers or the request expires (`runs.waitForApproval`).
	 *
	 * With `options.idempotencyKey`, repeated calls return the same `runId` and start only one run
	 * (`created: false` for the repeats). Without it every call starts a new run. A repeat must send
	 * the same `input` and `context`. A repeat that finds the run `failed` with cause `'lost'` or
	 * `'dispatch'` (`retryable: true`) starts the run's next attempt and returns `created: true`,
	 * up to `runs.maxAttempts` attempts (default 3).
	 *
	 * `options.owner` scopes the idempotency key and the session key: the same key under two owners
	 * gives two runs and two sessions. It is stored with the run and is the partition
	 * {@link listRuns} reads.
	 *
	 * Like any Agent method, this has no authorization of its own: an app that exposes it (or
	 * `getRun()` / `cancelRun()`) through an API must check the caller itself. A run id is not a
	 * secret once it has been handed to a client.
	 *
	 * @throws InvalidUsage when runs are not enabled, when `input` or the context (as JSON) is larger
	 *   than 64 KiB, when the context is not JSON-serializable, when an option is out of range
	 *   (`idempotencyKey` / `sessionKey` / `owner` 1 to 512 characters, `owner` not starting with
	 *   `bb-agent.`, `timeoutMinutes` an integer 1 to 480), or when a repeat with the same
	 *   `idempotencyKey` sends a different `input` or `context`.
	 * @throws InvalidModelConfig when the agent declares a `toolContextSchema` and `options.context` doesn't match it.
	 * @throws StreamFailed (on AWS) when the AgentCore Runtime ARN is not configured, or the runtime
	 *   did not acknowledge the run (no answer within the acknowledgement timeout, a lost connection,
	 *   or an HTTP 408 or 5xx answer). Other invoke failures (another 4xx answer such as AccessDenied
	 *   or Throttling, or an error before
	 *   the request was sent) are rethrown as the SDK raised them. Either way the run is recorded as
	 *   `failed` with cause `'dispatch'`, unless the runtime already started it.
	 */
	async submit(input: string, options?: SubmitOptions<TContext>): Promise<SubmitResult> {
		const { store: runs, config: runsConfig } = this.requireRuns('submit');
		if (typeof input !== 'string')
			throw blocksAgentError(AgentErrors.InvalidUsage, 'submit() input must be a string.');
		if (Buffer.byteLength(input, 'utf8') > MAX_RUN_PAYLOAD_BYTES) {
			throw blocksAgentError(
				AgentErrors.InvalidUsage,
				`submit() input must be at most ${MAX_RUN_PAYLOAD_BYTES} bytes (UTF-8). Put large documents in a FileBucket and pass a reference.`,
			);
		}
		const owner = resolveRunOwner(options?.owner, 'submit');
		assertRunKey('idempotencyKey', options?.idempotencyKey);
		assertRunKey('sessionKey', options?.sessionKey);
		const timeoutMinutes = options?.timeoutMinutes;
		if (
			timeoutMinutes !== undefined &&
			(!Number.isInteger(timeoutMinutes) || timeoutMinutes < 1 || timeoutMinutes > MAX_RUN_TIMEOUT_MINUTES)
		) {
			throw blocksAgentError(
				AgentErrors.InvalidUsage,
				`submit() timeoutMinutes must be an integer from 1 to ${MAX_RUN_TIMEOUT_MINUTES}, got ${String(timeoutMinutes)}.`,
			);
		}
		const context = this.resolveContext(options?.context);
		let contextJson: string | undefined;
		try {
			contextJson = context === undefined ? undefined : JSON.stringify(context);
		} catch {
			throw blocksAgentError(
				AgentErrors.InvalidUsage,
				'submit() context must be JSON-serializable: it is stored with the run and sent to the runtime as JSON.',
			);
		}
		if (contextJson !== undefined && Buffer.byteLength(contextJson, 'utf8') > MAX_RUN_PAYLOAD_BYTES) {
			throw blocksAgentError(
				AgentErrors.InvalidUsage,
				`submit() context must be at most ${MAX_RUN_PAYLOAD_BYTES} bytes as JSON.`,
			);
		}
		// Hashed after the JSON round trip, so the hash covers what is stored and sent.
		const payloadHash = runPayloadHash(input, contextJson === undefined ? undefined : JSON.parse(contextJson));

		const runId = runIdFor(owner, options?.idempotencyKey);
		let attempt = 1;
		const createdAt = Date.now();
		const submitId = randomUUID();
		const record: RunRecord = withoutUndefined({
			runId,
			owner,
			submitId,
			idempotencyKey: options?.idempotencyKey,
			sessionKey: options?.sessionKey,
			input,
			context: contextJson,
			payloadHash,
			status: 'queued' as const,
			attempt,
			createdAt,
			queuedAt: createdAt,
			updatedAt: createdAt,
			timeoutMinutes,
			deadlineAt: timeoutMinutes === undefined ? undefined : createdAt + timeoutMinutes * 60_000,
			cancelRequested: false,
		});
		try {
			await runs.put({ runId }, record, { ifNotExists: true, expiresAt: runExpiry(record) });
		} catch (err) {
			if (!isBlocksError(err, KVStoreErrors.ConditionalCheckFailed)) throw err;
			// The idempotency key was used before: that submission's run is the answer, unless it
			// died of an infrastructure failure and has attempts left.
			const next = await this.retryRun(runId, payloadHash, submitId);
			if (next === 'missing') {
				// The write saw a run that reads no longer see: past its retention, not yet deleted.
				// Start a new run in its place.
				if (!(await this.replaceExpiredRun(runId, record, submitId))) return { runId, created: false };
			} else if (next === undefined) {
				return { runId, created: false };
			} else {
				attempt = next;
			}
		}

		try {
			// The context crosses the wire as its JSON text's value, as for stream() (see dispatchTurn).
			await this.dispatchTurn({
				message: input,
				channelId: `run/${runId}`,
				userId: RUN_PRINCIPAL,
				context,
				run: { runId, attempt },
			});
		} catch (err) {
			// The runtime never got the run, so nothing will ever start it. Record that (a caller can
			// submit again) instead of leaving it queued until getRun() reports it lost.
			try {
				const { maxAttempts } = runsConfig;
				await this.transitionRun(runId, (current) =>
					current.status === 'queued' && current.attempt === attempt && current.claimId === undefined
						? {
								status: 'failed',
								cause: 'dispatch',
								retryable: current.attempt < maxAttempts,
								error: this.runFailure(err).error,
								endedAt: Date.now(),
							}
						: null,
				);
			} catch (recordErr) {
				this.log.error('Failed to record run dispatch failure', {
					runId,
					error: recordErr instanceof Error ? recordErr.message : String(recordErr),
				});
			}
			throw err;
		}
		return { runId, created: true };
	}

	/**
	 * A repeated idempotent submit whose key's run is past its retention but not yet deleted by
	 * DynamoDB: the write of the new run fails on the stored item while reads no longer see it.
	 * Write `record` in its place and return true; false when a live run is the answer, or a
	 * concurrent submit replaced the expired run first.
	 */
	private async replaceExpiredRun(runId: string, record: RunRecord, submitId: string): Promise<boolean> {
		const runs = this.requireRuns('submit').store;
		const stale = await runs.get({ runId }, { includeExpired: true });
		// A live run (one a concurrent submit just wrote, say) is the answer to the repeat, never replaced.
		if (stale && runExpiry(stale).getTime() > Date.now()) return false;
		try {
			if (stale) {
				// Conditional writes still see the expired item, so match it exactly: a concurrent
				// submit that replaced it first makes this write fail, and only that submit dispatches.
				await runs.put({ runId }, record, {
					ifFieldEquals: {
						createdAt: stale.createdAt,
						attempt: stale.attempt,
						status: stale.status,
						updatedAt: stale.updatedAt,
					},
					expiresAt: runExpiry(record),
				});
			} else {
				// DynamoDB deleted it between the reads.
				await runs.put({ runId }, record, { ifNotExists: true, expiresAt: runExpiry(record) });
			}
			return true;
		} catch (err) {
			if (!isBlocksError(err, KVStoreErrors.ConditionalCheckFailed)) throw err;
			// Our own write, landed but its response lost, fails on the SDK's resend: still ours to dispatch.
			return this.isOwnQueuedAttempt(
				await runs.get({ runId }, { consistentRead: true }),
				submitId,
				record.attempt,
			);
		}
	}

	/**
	 * Whether `record` is the attempt `attempt` that the submit `submitId` queued, still waiting for
	 * its first dispatch. A submit whose write landed but whose response was lost sees its write fail
	 * on the SDK's resend: this tells that case apart from another caller's write.
	 */
	private isOwnQueuedAttempt(record: RunRecord | null, submitId: string, attempt: number): boolean {
		return (
			!!record &&
			record.submitId === submitId &&
			record.attempt === attempt &&
			record.status === 'queued' &&
			record.claimId === undefined
		);
	}

	/**
	 * A repeated idempotent submit: re-queue the run as its next attempt when it ended retryable
	 * (`'lost'` or `'dispatch'`) with attempts left, and return that attempt; otherwise undefined
	 * (the existing run is the answer), or `'missing'` when no live record is found (see
	 * {@link replaceExpiredRun}). Throws InvalidUsage when the repeat's payload differs.
	 */
	private async retryRun(
		runId: string,
		payloadHash: string,
		submitId: string,
	): Promise<number | 'missing' | undefined> {
		const { maxAttempts } = this.requireRuns('submit').config;
		const { record, written } = await this.transitionRun(runId, (current) => {
			if (current.payloadHash !== payloadHash) return null;
			if (
				!TERMINAL_RUN_STATUSES.has(current.status) ||
				current.retryable !== true ||
				current.attempt >= maxAttempts
			)
				return null;
			// A run someone asked to cancel is never started again, whatever ended its last attempt.
			if (current.cancelRequested) return null;
			const now = Date.now();
			// A fresh attempt: the outcome fields of the previous one are cleared (an `undefined` field
			// is dropped from the stored record), and the attempt gets the run's timeout anew. The
			// previous attempt's result key and runtime session are never reused (both carry the attempt).
			return {
				status: 'queued',
				attempt: current.attempt + 1,
				submitId,
				queuedAt: now,
				// The timeout is measured from this attempt's queue time, which every attempt resets
				// (createdAt never moves, so measuring from it would grow the timeout each retry). A run
				// recorded before timeoutMinutes was stored falls back to the previous attempt's span.
				deadlineAt:
					current.timeoutMinutes !== undefined
						? now + current.timeoutMinutes * 60_000
						: current.deadlineAt === undefined
							? undefined
							: now + (current.deadlineAt - current.queuedAt),
				cancelRequested: false,
				step: undefined,
				waitingSince: undefined,
				pendingApprovals: undefined,
				resumeWith: undefined,
				decisions: undefined,
				claimId: undefined,
				startedAt: undefined,
				heartbeatAt: undefined,
				endedAt: undefined,
				cause: undefined,
				error: undefined,
				errorName: undefined,
				retryable: undefined,
				resultRef: undefined,
				usage: undefined,
			};
		});
		if (!record) return 'missing';
		if (record.payloadHash !== payloadHash) {
			throw blocksAgentError(
				AgentErrors.InvalidUsage,
				'submit() idempotencyKey was already used with a different input or context.',
			);
		}
		// Only the submit that wrote the new attempt dispatches it: a concurrent repeat that lost the
		// conditional write reads the queued attempt and returns created: false. The writer can see its
		// own write fail too (a resend after a lost response); it knows the attempt by its submitId.
		return written || this.isOwnQueuedAttempt(record, submitId, record.attempt) ? record.attempt : undefined;
	}

	/**
	 * The state of a headless run, with its `text` and `output` once it succeeded, or null when no
	 * run has this id (including a malformed id, which is not looked up). Requires `AgentConfig.runs`.
	 *
	 * Detects runs that died: a running run without a heartbeat for `runs.lostAfterSeconds`, or a
	 * queued run that did not start in that time, is recorded and returned as `failed` with cause
	 * `'lost'` (`retryable: true` while it has attempts left). A run past its `timeoutMinutes` is
	 * recorded as `stopped` with cause `'timeout'`. A `waiting` run whose approval requests expired
	 * gets `runs.waitForApproval.onExpiry` applied: with `'deny'` it is queued again with the
	 * requests denied (and dispatched), with `'fail'` it ends `failed` with cause `'interrupt'`.
	 * Otherwise the record is only read.
	 *
	 * A succeeded run whose stored result is gone is returned with `resultMissing: true` and no
	 * `text` or `output`. `output` is checked against the current `runs.outputSchema`; a stored value
	 * that no longer matches is left out and `outputInvalid` is set.
	 *
	 * With `options.owner`, a run submitted under another owner is returned as null, as if it did not
	 * exist (and is not checked for being lost). Pass it when the run id comes from a client.
	 *
	 * Run records and results expire 30 days after the run was submitted.
	 *
	 * @throws InvalidUsage when runs are not enabled, or when `options.owner` is malformed.
	 * @throws RunDataCorrupt when the stored context or result of the run is not valid JSON.
	 */
	async getRun(runId: string, options?: RunLookupOptions): Promise<AgentRun<TRunOutput> | null> {
		const runs = this.requireRuns('getRun').store;
		const owner = this.lookupOwner(options, 'getRun');
		if (!isRunId(runId)) return null;
		const record = await runs.get({ runId }, { consistentRead: true });
		if (!record || (owner !== undefined && record.owner !== owner)) return null;
		return this.toAgentRun(await this.refreshRun(record));
	}

	/**
	 * Wait for a headless run to reach a final status (`succeeded`, `failed`, `stopped` or
	 * `cancelled`) and return it, or null when no run has this id. Requires `AgentConfig.runs`.
	 *
	 * Reads the run with `getRun()` every `pollIntervalSeconds` (default 2), so a run that died
	 * is recorded as lost and returned. A `waiting` run is not final: the wait goes on until it is
	 * answered (or its approvals expire) and ends. When `timeoutSeconds` (default 600) passes first, returns the
	 * run as it is then: check `status` before reading `text` or `output`. Waiting does not stop the
	 * run; call `cancelRun()` for that.
	 *
	 * This is for scripts, tests and jobs. A request handler should return the run id and let the
	 * caller poll: a run can last longer than the request (API Gateway ends one after 29 seconds).
	 *
	 * @example
	 * ```typescript
	 * const { runId } = await agent.submit('Summarize the open incidents');
	 * const run = await agent.waitForRun(runId, { timeoutSeconds: 300 });
	 * if (run?.status === 'succeeded') console.log(run.output);
	 * ```
	 *
	 * @throws InvalidUsage when runs are not enabled, or when `timeoutSeconds` or
	 *   `pollIntervalSeconds` is not a positive number (`timeoutSeconds` at most 480 minutes).
	 * @throws RunDataCorrupt when the stored context or result of the run is not valid JSON.
	 */
	async waitForRun(runId: string, options?: WaitForRunOptions): Promise<AgentRun<TRunOutput> | null> {
		this.requireRuns('waitForRun');
		const lookup = options?.owner === undefined ? undefined : { owner: options.owner };
		this.lookupOwner(lookup, 'waitForRun');
		const timeoutSeconds = options?.timeoutSeconds ?? DEFAULT_WAIT_TIMEOUT_SECONDS;
		const pollSeconds = options?.pollIntervalSeconds ?? DEFAULT_WAIT_POLL_SECONDS;
		if (
			typeof timeoutSeconds !== 'number' ||
			!(timeoutSeconds > 0) ||
			timeoutSeconds > MAX_RUN_TIMEOUT_MINUTES * 60
		) {
			throw blocksAgentError(
				AgentErrors.InvalidUsage,
				`waitForRun() timeoutSeconds must be a number above 0 and at most ${MAX_RUN_TIMEOUT_MINUTES * 60}, got ${String(timeoutSeconds)}.`,
			);
		}
		if (typeof pollSeconds !== 'number' || !(pollSeconds > 0) || !Number.isFinite(pollSeconds)) {
			throw blocksAgentError(
				AgentErrors.InvalidUsage,
				`waitForRun() pollIntervalSeconds must be a number above 0, got ${String(pollSeconds)}.`,
			);
		}
		const end = Date.now() + timeoutSeconds * 1000;
		for (;;) {
			const run = await this.getRun(runId, lookup);
			if (!run || TERMINAL_RUN_STATUSES.has(run.status)) return run;
			const left = end - Date.now();
			if (left <= 0) return run;
			// The last sleep is cut short so the call returns at its timeout, not up to one interval later.
			await new Promise<void>((resolve) => setTimeout(resolve, Math.min(pollSeconds * 1000, left)));
		}
	}

	/**
	 * Cancel a headless run, returning its state after the request, or null when no run has this id.
	 * Requires `AgentConfig.runs`.
	 *
	 * A queued or waiting run is cancelled at once. A running run is marked `cancelRequested` and stops between
	 * model and tool calls: a tool call in progress finishes first, and no further model or tool call
	 * starts. The runner sees the request at once when it runs in this process (locally, or in the
	 * same container), otherwise at its next step boundary (it reads the record at most once a
	 * second) or heartbeat (`runs.heartbeatSeconds`), whichever comes first. The run then ends as
	 * `cancelled`. A run whose turn finished before the runner saw the request records that turn's
	 * outcome (for example `succeeded`) with `cancelRequested: true`.
	 * A run that already ended is returned unchanged.
	 *
	 * With `options.owner`, a run submitted under another owner is left alone and null is returned,
	 * as if it did not exist. Pass it when the run id comes from a client.
	 *
	 * @throws InvalidUsage when runs are not enabled, when `runId` is not a run id, or when
	 *   `options.owner` is malformed.
	 */
	async cancelRun(runId: string, options?: RunLookupOptions): Promise<AgentRun<TRunOutput> | null> {
		this.requireRuns('cancelRun');
		const owner = this.lookupOwner(options, 'cancelRun');
		if (!isRunId(runId))
			throw blocksAgentError(AgentErrors.InvalidUsage, 'cancelRun() requires a run id returned by submit().');
		let foreign = false;
		const { record, written } = await this.transitionRun(runId, (current) => {
			if (owner !== undefined && current.owner !== owner) {
				foreign = true;
				return null;
			}
			if (current.status === 'queued' || current.status === 'waiting')
				return {
					status: 'cancelled',
					cause: 'cancelled',
					cancelRequested: true,
					endedAt: Date.now(),
					pendingApprovals: undefined,
					waitingSince: undefined,
					resumeWith: undefined,
				};
			if (current.status === 'running' && !current.cancelRequested) return { cancelRequested: true };
			return null;
		});
		// A run ended between steps holds no runner, so the attempt's session is deleted here.
		if (written && record?.status === 'cancelled') await this.discardRunSession(record);
		// The runner is in this process: abort its turn now instead of at its next read of the record.
		// Only under the claim the record names, so a stale entry never aborts another attempt.
		if (record?.status === 'running' && record.cancelRequested) {
			const local = localRuns.get(runId);
			if (local && local.claimId === record.claimId) local.abort();
		}
		return record && !foreign ? this.toAgentRun(record) : null;
	}

	/**
	 * Answer the approval requests of a `waiting` run. The run is queued again and continues its
	 * turn with the answers: a `needsApproval` tool runs when `approved` is true and is denied
	 * otherwise, and a tool that called `interrupt` gets the `response` text. Returns the run as
	 * queued, or null when no run has this id. Requires `AgentConfig.runs`.
	 *
	 * Every request in `pendingApprovals` must be answered in the one call, and only those: the
	 * answers are bound to the request ids, which the agent ties to the tool calls. A run that is not
	 * waiting (answered already, cancelled, ended, or its requests expired) gets RunNotWaiting and is
	 * not changed, so a second or late answer never acts twice. The answers are kept in
	 * `AgentRun.decisions`, with `options.userId`.
	 *
	 * Call it from `runs.onWaiting`, from a reviewer agent, or from an API a person answers through.
	 * Like any Agent method it has no authorization of its own: check that the caller may approve
	 * the run's tool calls. With `options.owner`, a run submitted under another owner is left alone
	 * and null is returned, as if it did not exist. Pass it when the run id comes from a client.
	 *
	 * @example
	 * ```typescript
	 * const run = await agent.getRun(runId);
	 * if (run?.status === 'waiting') {
	 *   await agent.resolveRun(
	 *     runId,
	 *     run.pendingApprovals!.map((a) => ({ interruptId: a.interruptId, approved: a.tool === 'readTicket' })),
	 *     { userId: 'reviewer-1' },
	 *   );
	 * }
	 * ```
	 *
	 * @throws InvalidUsage when runs are not enabled, when `runId` is not a run id, when
	 *   `options.owner` or `options.userId` is malformed (`userId` 1 to 512 characters), when an
	 *   answer is malformed (exactly one of `approved` and `response`, `response` 1 to 16,384
	 *   characters, no request twice), or when the answers do not name exactly the pending requests.
	 * @throws RunNotWaiting when the run is not waiting for approval.
	 * @throws StreamFailed (on AWS) when the runtime did not acknowledge the continued run, as for
	 *   `submit()`. The run is then recorded as `failed` with cause `'dispatch'` (not retryable: its
	 *   tools already ran).
	 */
	async resolveRun(
		runId: string,
		responses: readonly ResolveRunResponse[],
		options?: ResolveRunOptions,
	): Promise<AgentRun<TRunOutput> | null> {
		this.requireRuns('resolveRun');
		const owner = this.lookupOwner(options, 'resolveRun');
		if (!isRunId(runId))
			throw blocksAgentError(AgentErrors.InvalidUsage, 'resolveRun() requires a run id returned by submit().');
		assertRunKey('userId', options?.userId, 'resolveRun');
		const answers = validateResolveResponses(responses, APPROVE_RESPONSE, DENY_RESPONSE, MAX_PENDING_APPROVALS);
		// Set by the last decision: the transition may decide again on a fresh read.
		const outcome: { foreign?: boolean; refusal?: Error; expired?: boolean } = {};
		const { record, written } = await this.transitionRun(runId, (current) => {
			outcome.foreign = outcome.expired = undefined;
			outcome.refusal = undefined;
			if (owner !== undefined && current.owner !== owner) {
				outcome.foreign = true;
				return null;
			}
			const pending = current.pendingApprovals;
			if (current.status !== 'waiting' || !pending?.length) {
				outcome.refusal = blocksAgentError(
					AgentErrors.RunNotWaiting,
					`Run ${runId} is not waiting for approval (status ${current.status}).`,
				);
				return null;
			}
			const now = Date.now();
			// Past the deadline the expiry is the answer: it is recorded, and this late one refused.
			const expiry = this.approvalExpiryPatch(current, now);
			if (expiry) {
				outcome.expired = true;
				outcome.refusal = blocksAgentError(
					AgentErrors.RunNotWaiting,
					`Run ${runId} is not waiting for approval: its requests expired.`,
				);
				return expiry;
			}
			const byId = new Map(pending.map((p) => [p.interruptId, p]));
			const unknown = answers.find((a) => !byId.has(a.interruptId));
			const missing = pending.filter((p) => !answers.some((a) => a.interruptId === p.interruptId));
			if (unknown || missing.length) {
				outcome.refusal = blocksAgentError(
					AgentErrors.InvalidUsage,
					unknown
						? `resolveRun() interrupt ${JSON.stringify(unknown.interruptId)} is not one run ${runId} waits for.`
						: `resolveRun() must answer every pending approval of run ${runId}; missing ${missing.map((p) => JSON.stringify(p.interruptId)).join(', ')}.`,
				);
				return null;
			}
			const decisions = answers.map((a) => {
				const request = byId.get(a.interruptId) as NonNullable<RunRecord['pendingApprovals']>[number];
				return withoutUndefined({
					interruptId: a.interruptId,
					name: request.name,
					tool: request.tool,
					approved: a.approved ?? isApproval(a.response),
					response: a.text,
					userId: options?.userId,
					decidedAt: now,
				});
			});
			return resumePatch(
				current,
				now,
				answers.map(({ interruptId, response }) => ({ interruptId, response })),
				appendDecisions(current.decisions, decisions),
			);
		});
		if (!record || outcome.foreign) return null;
		if (outcome.expired) {
			if (written) await this.continueAfterWait(record);
			throw outcome.refusal;
		}
		if (outcome.refusal) throw outcome.refusal;
		if (!written) {
			throw blocksAgentError(
				AgentErrors.RunNotWaiting,
				`Run ${runId} changed while it was being answered; read it again with getRun().`,
			);
		}
		await this.dispatchRunStep(record);
		return this.toAgentRun(record);
	}

	/**
	 * List the headless runs of one owner, newest first, one page at a time. Requires `AgentConfig.runs`.
	 *
	 * `options.owner` selects the owner passed to `submit()`; without it, the runs submitted without
	 * an owner. `options.status` keeps only runs with that status. Pass the returned `cursor` with the
	 * same `owner` and `status` to read the next page; it is absent at the end.
	 *
	 * The list reads an index, which on AWS is eventually consistent, and shows each run's status as
	 * last recorded: a run that died is listed as `running` until {@link getRun} records it lost. A
	 * `waiting` run whose approval requests expired is updated as {@link getRun} does. A
	 * page with a `status` filter reads at most 10 × `limit` runs, so it can hold fewer than `limit`
	 * runs and still have a `cursor`.
	 *
	 * Like any Agent method, this has no authorization of its own: check that the caller may list
	 * the owner's runs.
	 *
	 * @example
	 * ```typescript
	 * const page = await agent.listRuns({ owner: tenantId, status: 'running', limit: 20 });
	 * for (const run of page.runs) console.log(run.runId, run.status);
	 * const next = page.cursor ? await agent.listRuns({ owner: tenantId, status: 'running', cursor: page.cursor }) : undefined;
	 * ```
	 *
	 * @throws InvalidUsage when runs are not enabled, when `owner` is malformed, when `limit` is not
	 *   an integer from 1 to 100, when `status` is not a run status, or when `cursor` is not one this
	 *   method returned for the same owner.
	 */
	async listRuns(options?: ListRunsOptions): Promise<ListRunsResult> {
		const runs = this.requireRuns('listRuns').store;
		const owner = resolveRunOwner(options?.owner, 'listRuns');
		const limit = options?.limit ?? DEFAULT_LIST_RUNS_LIMIT;
		if (!Number.isInteger(limit) || limit < 1 || limit > MAX_LIST_RUNS_LIMIT) {
			throw blocksAgentError(
				AgentErrors.InvalidUsage,
				`listRuns() limit must be an integer from 1 to ${MAX_LIST_RUNS_LIMIT}, got ${String(limit)}.`,
			);
		}
		const status = options?.status ?? undefined;
		if (status !== undefined && !(runStatusValues as readonly string[]).includes(status)) {
			throw blocksAgentError(
				AgentErrors.InvalidUsage,
				`listRuns() status must be one of ${runStatusValues.join(', ')}.`,
			);
		}
		const cursor = options?.cursor ?? undefined;
		if (cursor !== undefined && typeof cursor !== 'string')
			throw blocksAgentError(AgentErrors.InvalidUsage, 'listRuns() cursor must be a string.');
		// The status filter is applied to the index entries read, so a filtered page reads more of
		// them (bounded) to fill `limit`. The KVStore cursor is the position after the last entry the
		// loop consumed, so stopping early at `limit` loses nothing.
		const found: AgentRunSummary[] = [];
		let next: string | undefined;
		try {
			const page = runs.query({
				index: 'byOwner',
				where: { owner: { equals: owner } },
				order: 'desc',
				limit: status === undefined ? limit : limit * 10,
				cursor,
			});
			for await (const { value } of page) {
				// Expiry is applied here as in getRun(), so a list of waiting runs never shows one whose
				// requests expired. Only waiting rows are checked: lost runs are left to getRun().
				const row = value.status === 'waiting' ? await this.refreshRun(value) : value;
				if (status === undefined || row.status === status) found.push(this.toRunSummary(row));
				if (found.length === limit) break;
			}
			next = page.cursor;
		} catch (err) {
			if (isBlocksError(err, KVStoreErrors.InvalidQuery)) {
				throw blocksAgentError(
					AgentErrors.InvalidUsage,
					'listRuns() cursor must be one listRuns() returned for the same owner.',
				);
			}
			throw err;
		}
		return next === undefined ? { runs: found } : { runs: found, cursor: next };
	}

	/** The stored owner `options.owner` names, or undefined when the lookup checks no owner. */
	private lookupOwner(options: RunLookupOptions | undefined, method: string): string | undefined {
		return options?.owner === undefined ? undefined : resolveRunOwner(options.owner, method);
	}

	/** The run table and config, or InvalidUsage naming `method` when `AgentConfig.runs` is not set. */
	private requireRuns(method: string): { store: RunsStore; config: ResolvedRunsConfig } {
		if (!this.runs)
			throw blocksAgentError(
				AgentErrors.InvalidUsage,
				`${method}() failed: runs are not enabled on this agent: set the runs option.`,
			);
		return this.runs;
	}

	/**
	 * Apply one state change to a run record: `decide` gets the current record and returns the
	 * fields to change, or null to leave it as it is. The write is conditioned on the status,
	 * attempt, claim, cancel flag and heartbeat it read, so a concurrent writer (the runner's heartbeat,
	 * `cancelRun()`, `getRun()`'s lost detection) makes it fail; it is then decided again on a fresh
	 * read, up to {@link RUN_TRANSITION_ATTEMPTS} times. Returns the record as written or last read
	 * (null when there is no record), and whether this call wrote it.
	 */
	private async transitionRun(
		runId: string,
		decide: (current: RunRecord) => Partial<RunRecord> | null,
	): Promise<RunTransition> {
		const runs = this.requireRuns('transitionRun').store;
		let current: RunRecord | null = null;
		for (let i = 0; i < RUN_TRANSITION_ATTEMPTS; i++) {
			current = await runs.get({ runId }, { consistentRead: true });
			if (!current) return { record: null, written: false };
			const patch = decide(current);
			if (!patch) return { record: current, written: false };
			const next: RunRecord = withoutUndefined({ ...current, ...patch, updatedAt: Date.now() });
			try {
				await runs.put({ runId }, next, {
					ifFieldEquals: {
						status: current.status,
						attempt: current.attempt,
						cancelRequested: current.cancelRequested,
						...(current.step !== undefined && { step: current.step }),
						...(current.claimId !== undefined && { claimId: current.claimId }),
						...(current.heartbeatAt !== undefined && { heartbeatAt: current.heartbeatAt }),
					},
					expiresAt: runExpiry(current),
				});
				return { record: next, written: true };
			} catch (err) {
				if (!isBlocksError(err, KVStoreErrors.ConditionalCheckFailed)) throw err;
			}
		}
		this.log.warn('Run state change lost to concurrent writers', { runId });
		return { record: current, written: false };
	}

	/**
	 * The change getRun() records for a run that can no longer finish on its own, or null: past its
	 * deadline it is stopped; without a heartbeat (or, queued, without a start) for
	 * `lostAfterSeconds` it is lost; waiting past its requests' `expiresAt`, it gets
	 * `runs.waitForApproval.onExpiry` (see {@link approvalExpiryPatch}). Final records are never changed.
	 */
	private staleRunPatch(record: RunRecord, now: number): Partial<RunRecord> | null {
		if (TERMINAL_RUN_STATUSES.has(record.status)) return null;
		// A waiting run holds no runner, so it is neither timed out nor lost: only its requests expire.
		if (record.status === 'waiting') return this.approvalExpiryPatch(record, now);
		const { lostAfterMs, maxAttempts } = this.requireRuns('getRun').config;
		if (record.deadlineAt !== undefined && now >= record.deadlineAt) {
			return {
				status: 'stopped',
				cause: 'timeout',
				retryable: false,
				error: 'Run exceeded its timeoutMinutes.',
				endedAt: now,
			};
		}
		// A retried attempt is measured from when it was queued, not from the run's creation.
		const lastSignOfLife =
			record.status === 'running' ? (record.heartbeatAt ?? record.startedAt ?? record.queuedAt) : record.queuedAt;
		if (now - lastSignOfLife > lostAfterMs) {
			// A cancel was asked for and the runner died before it could honour it: the run ends
			// cancelled, never lost and retryable, so a resubmit cannot start it again.
			if (record.cancelRequested)
				return { status: 'cancelled', cause: 'cancelled', retryable: false, endedAt: now };
			const error = record.status === 'running' ? 'Run stopped sending heartbeats.' : 'Run never started.';
			return { status: 'failed', cause: 'lost', retryable: record.attempt < maxAttempts, error, endedAt: now };
		}
		return null;
	}

	/**
	 * `record` with the change {@link staleRunPatch} decides applied, or as it is when there is none.
	 * A waiting run whose requests expired continues (`'deny'`) or ends (`'fail'`), see
	 * {@link continueAfterWait}. A failure to dispatch the continued run is logged here, since the
	 * caller only reads; the run is then recorded as failed.
	 */
	private async refreshRun(record: RunRecord): Promise<RunRecord> {
		if (!this.staleRunPatch(record, Date.now())) return record;
		const seen: { waiting?: boolean } = {};
		// Decided again on the record the write is conditioned on: a heartbeat may have landed since.
		const { record: next, written } = await this.transitionRun(record.runId, (current) => {
			seen.waiting = current.status === 'waiting';
			return this.staleRunPatch(current, Date.now());
		});
		if (!next) return record;
		if (!written || !seen.waiting) return next;
		try {
			await this.continueAfterWait(next);
		} catch (err) {
			this.log.error('Run could not be continued after its approvals expired', {
				runId: next.runId,
				error: err instanceof Error ? err.message : String(err),
			});
			return (
				(await this.requireRuns('getRun').store.get({ runId: next.runId }, { consistentRead: true })) ?? next
			);
		}
		return next;
	}

	/**
	 * After a write that ended a run's wait: dispatch the next step of a run queued again, or delete
	 * the attempt's session of a run that ended (nobody runs its turn to do it).
	 */
	private async continueAfterWait(record: RunRecord): Promise<void> {
		if (record.status === 'queued') await this.dispatchRunStep(record);
		else if (TERMINAL_RUN_STATUSES.has(record.status)) await this.discardRunSession(record);
	}

	/**
	 * Dispatch the step `record` was queued for after its wait. When the runtime never gets it, the
	 * run is recorded as `failed` with cause `'dispatch'`, not retryable (its tools already ran), and
	 * the error is rethrown.
	 */
	private async dispatchRunStep(record: RunRecord): Promise<void> {
		const { runId, attempt } = record;
		const step = record.step ?? 1;
		const context =
			record.context === undefined ? undefined : parseRunJson<TContext>(record.context, 'context', runId);
		try {
			await this.dispatchTurn({
				message: record.input,
				channelId: `run/${runId}`,
				userId: RUN_PRINCIPAL,
				context,
				run: { runId, attempt, step },
			});
		} catch (err) {
			try {
				const { record: failed, written } = await this.transitionRun(runId, (current) =>
					current.status === 'queued' &&
					current.attempt === attempt &&
					(current.step ?? 1) === step &&
					current.claimId === undefined
						? {
								status: 'failed',
								cause: 'dispatch',
								retryable: false,
								error: this.runFailure(err).error,
								endedAt: Date.now(),
								resumeWith: undefined,
							}
						: null,
				);
				if (written && failed) await this.discardRunSession(failed);
			} catch (recordErr) {
				this.log.error('Failed to record run dispatch failure', {
					runId,
					error: recordErr instanceof Error ? recordErr.message : String(recordErr),
				});
			}
			throw err;
		}
	}

	/**
	 * The change that expires a waiting run's approval requests, or null while they are open. Every
	 * request is recorded in `decisions` as expired and denied. With `onExpiry: 'deny'` the run is
	 * queued again with the denials; with `'fail'` it ends `failed` with cause `'interrupt'`.
	 */
	private approvalExpiryPatch(record: RunRecord, now: number): Partial<RunRecord> | null {
		const pending = record.pendingApprovals;
		if (record.status !== 'waiting' || !pending?.length) return null;
		if (now < Math.min(...pending.map((p) => p.expiresAt))) return null;
		const decisions = appendDecisions(
			record.decisions,
			pending.map((p) =>
				withoutUndefined({
					interruptId: p.interruptId,
					name: p.name,
					tool: p.tool,
					approved: false,
					decidedAt: now,
					expired: true,
				}),
			),
		);
		if (this.requireRuns('getRun').config.onApprovalExpiry === 'fail') {
			return {
				status: 'failed',
				cause: 'interrupt',
				error: APPROVAL_EXPIRED_ERROR,
				retryable: false,
				endedAt: now,
				pendingApprovals: undefined,
				waitingSince: undefined,
				decisions,
			};
		}
		return resumePatch(
			record,
			now,
			pending.map((p) => ({ interruptId: p.interruptId, response: DENY_RESPONSE })),
			decisions,
		);
	}

	/**
	 * The session a run's turn runs in: the `sessionKey`'s, shared by the owner's runs with that key,
	 * or one of the attempt alone (see {@link runAttemptSessionId}).
	 */
	private runTurnSessionId(record: RunRecord): string {
		return record.sessionKey !== undefined
			? runSessionId(record.owner, record.sessionKey)
			: runAttemptSessionId(record.runId, record.attempt);
	}

	/**
	 * Delete the session of an attempt that ended, when it is one of the attempt alone. A
	 * `sessionKey`'s session is kept: the next run with that key continues it. A failed delete is
	 * only logged; the session is never used again.
	 */
	private async discardRunSession(record: RunRecord): Promise<void> {
		if (record.sessionKey !== undefined) return;
		try {
			await this.snapshotStorage.deleteSession({ sessionId: runAttemptSessionId(record.runId, record.attempt) });
		} catch (err) {
			this.log.warn('Run session could not be deleted', {
				runId: record.runId,
				error: err instanceof Error ? err.message : String(err),
			});
		}
	}

	/** Call `runs.onWaiting` with the run as stored, while it still waits. What it throws is only logged. */
	private async notifyWaiting(runId: string): Promise<void> {
		const runsConfig = this.config.runs;
		if (!runsConfig?.onWaiting) return;
		try {
			const record = await this.requireRuns('submit').store.get({ runId }, { consistentRead: true });
			if (record?.status !== 'waiting') return;
			await runsConfig.onWaiting(await this.toAgentRun(record));
		} catch (err) {
			this.log.error('runs.onWaiting threw', {
				runId,
				error: err instanceof Error ? err.message : String(err),
				...errorCauseShape(err),
			});
		}
	}

	/** The public view of a run record, with the stored result of a run that succeeded. */
	private async toAgentRun(record: RunRecord): Promise<AgentRun<TRunOutput>> {
		// The claim, the submit id, the payload hash, the attempt's queue time, its step, the stored
		// timeout and the answers a step resumes with are bookkeeping, not part of the view.
		const {
			resultRef,
			context,
			owner,
			claimId: _claimId,
			submitId: _submitId,
			payloadHash: _payloadHash,
			queuedAt: _queuedAt,
			step: _step,
			timeoutMinutes: _timeoutMinutes,
			resumeWith: _resumeWith,
			pendingApprovals,
			...rest
		} = record;
		const run: AgentRun<TRunOutput> = { ...rest, ...(owner !== DEFAULT_RUN_OWNER && { owner }) };
		if (context !== undefined) run.context = parseRunJson<JSONValue>(context, 'context', record.runId);
		if (pendingApprovals) {
			run.pendingApprovals = pendingApprovals.map(({ input, reason, ...approval }) =>
				withoutUndefined({
					...approval,
					input:
						input === undefined
							? undefined
							: parseRunJson<JSONValue>(input, 'approval input', record.runId),
					reason:
						reason === undefined
							? undefined
							: parseRunJson<JSONValue>(reason, 'approval reason', record.runId),
				}),
			);
		}
		if (resultRef) {
			const file = await this.sessionBucket.get(resultRef);
			if (file) {
				const result = parseRunJson<{ text?: string; output?: unknown }>(
					file.body.toString(),
					'result',
					record.runId,
				);
				run.text = result.text;
				if (result.output !== undefined) {
					// A result outlives deploys (30 days), so it is checked against the schema configured
					// now: a value written under an older schema is flagged instead of returned with a type
					// it no longer has.
					const schema = this.config.runs?.outputSchema;
					const checked = schema ? schema.safeParse(result.output) : undefined;
					if (checked && !checked.success) run.outputInvalid = true;
					// The config is stored as AgentConfig<TContext>, so the schema's type is `unknown` here;
					// the subclass constructor took AgentConfig<TContext, TRunOutput>, so the parsed value
					// is a TRunOutput. Without a schema TRunOutput is `unknown` (see AgentConfig).
					else run.output = (checked ? checked.data : result.output) as TRunOutput;
				}
			} else {
				// The record can outlive its result object (S3 and DynamoDB expire on their own clocks):
				// say so instead of returning a succeeded run that silently has no text.
				run.resultMissing = true;
			}
		}
		return run;
	}

	/** The `listRuns()` view of a run record. */
	private toRunSummary(record: RunRecord): AgentRunSummary {
		return withoutUndefined({
			runId: record.runId,
			owner: record.owner === DEFAULT_RUN_OWNER ? undefined : record.owner,
			sessionKey: record.sessionKey,
			status: record.status,
			cause: record.cause,
			attempt: record.attempt,
			createdAt: record.createdAt,
			updatedAt: record.updatedAt,
			usage: record.usage,
		});
	}

	/**
	 * The client-safe cause and message of a failed run, by the same rule as a streamed turn's error
	 * chunk (see invokeTurn): a branded error's message, else 'Internal error'.
	 */
	private runFailure(
		err: unknown,
		structuredOutputError?: new (...args: never[]) => Error,
	): { cause: AgentRunCause; error: string; errorName?: string } {
		const chain = walkCauseChain(err);
		const modelAccessMessage =
			brandedModelUnavailableMessage(err) ?? classifyModelAccessError(err, this.singleModelId());
		if (modelAccessMessage)
			return { cause: 'model', error: modelAccessMessage, errorName: AgentErrors.ModelUnavailable };
		if (structuredOutputError && chain.some((e) => e instanceof structuredOutputError)) {
			return { cause: 'model', error: 'The model did not produce a result matching runs.outputSchema.' };
		}
		const wireSafe = chain.find(isWireSafeError);
		return { cause: 'error', error: wireSafe ? wireSafe.message : 'Internal error' };
	}

	/**
	 * Execute a headless run's turn and record its outcome. Called by invokeTurn for a payload with
	 * `run`, wherever turns run. Never rejects: every failure ends up in the record or the log.
	 *
	 * 1. Claims the run: queued → running with a fresh `claimId`, conditioned on the attempt, so a
	 *    duplicate delivery of the same dispatch (or a run cancelled before it started) does nothing.
	 *    The run is ours only when the record we get back names our `claimId`: a delivery that lost
	 *    the conditional write re-reads the winner's record, which names the winner's.
	 * 2. Heartbeats every `heartbeatSeconds` while the turn runs, each write conditioned on the claim.
	 *    A heartbeat that finds the run cancelled aborts the turn and keeps heartbeating until it ends,
	 *    since a tool call in progress finishes first and may outlast `lostAfterSeconds`. A heartbeat
	 *    that finds the run no longer running under our claim (getRun() recorded it lost) aborts the
	 *    turn; so does the deadline timer. Between heartbeats, the same cancel and claim check runs at
	 *    every step boundary of the loop (at most once per {@link RUN_CANCEL_CHECK_MS}), and a
	 *    cancelRun() in this process aborts the turn directly (see {@link localRuns}).
	 * 3. A turn that finished records its outcome, after `runs.checkOutput` (see {@link checkRunOutput}).
	 *    A turn that stopped because of an abort records `cancelled` (or `stopped` for the deadline).
	 * 4. Writes the result to the session bucket, then the final status, conditioned on the run still
	 *    being this claim's running run, retried with backoff (see {@link finishRun}). The result goes
	 *    first so a reader that sees `succeeded` always finds it.
	 */
	private async executeRun(run: RunDispatch, message: string, context: TContext | undefined): Promise<void> {
		const { runId, attempt } = run;
		const step = run.step ?? 1;
		if (!this.runs || !isRunId(runId)) {
			this.log.error('Run dispatched to an agent without runs enabled, or with a malformed run id', { runId });
			return;
		}
		const { store: runs, config } = this.runs;
		let timer: ReturnType<typeof setTimeout> | undefined;
		let deadlineTimer: ReturnType<typeof setTimeout> | undefined;
		let finished = false;
		const claimId = randomUUID();
		// The answers a continued step resumes its turn with, read by the claim.
		let resumeWith: RunRecord['resumeWith'];
		try {
			const startedAt = Date.now();
			const { record: claimed } = await this.transitionRun(runId, (current) => {
				if (
					current.status !== 'queued' ||
					current.attempt !== attempt ||
					(current.step ?? 1) !== step ||
					current.cancelRequested
				)
					return null;
				if (current.deadlineAt !== undefined && startedAt >= current.deadlineAt) {
					return {
						status: 'stopped',
						cause: 'timeout',
						retryable: false,
						error: 'Run exceeded its timeoutMinutes.',
						endedAt: startedAt,
					};
				}
				resumeWith = current.resumeWith;
				// A continued step keeps the attempt's start time; the heartbeat starts now.
				return {
					status: 'running',
					claimId,
					startedAt: step > 1 ? (current.startedAt ?? startedAt) : startedAt,
					heartbeatAt: startedAt,
					resumeWith: undefined,
				};
			});
			if (claimed?.status !== 'running' || claimed.attempt !== attempt || claimed.claimId !== claimId) {
				this.log.info('Run not started: it is not queued for this attempt', {
					runId,
					attempt,
					status: claimed?.status,
				});
				return;
			}

			// Why the turn was aborted; the first reason wins.
			let abortCause: 'cancelled' | 'timeout' | 'lost' | undefined;
			const controller = new AbortController();
			const abort = (cause: 'cancelled' | 'timeout' | 'lost'): void => {
				abortCause ??= cause;
				controller.abort();
			};
			const beat = async (): Promise<void> => {
				try {
					const current = await runs.get({ runId }, { consistentRead: true });
					if (
						!current ||
						current.attempt !== attempt ||
						current.status !== 'running' ||
						current.claimId !== claimId
					)
						return abort('lost');
					// Seen a cancel: abort, but keep beating below. The turn stops only between model and
					// tool calls, and without heartbeats a long tool call would get the run recorded lost.
					if (current.cancelRequested) abort('cancelled');
					const now = Date.now();
					// Conditioned on the claim and on the cancel flag read: a cancelRun() between the read
					// and this write wins, and the next beat sees it.
					await runs.put({ runId }, withoutUndefined({ ...current, heartbeatAt: now, updatedAt: now }), {
						ifFieldEquals: {
							status: 'running',
							attempt,
							claimId,
							cancelRequested: current.cancelRequested,
						},
						expiresAt: runExpiry(current),
					});
				} catch (err) {
					// A lost condition means another writer changed the record: the next beat reads it.
					if (!isBlocksError(err, KVStoreErrors.ConditionalCheckFailed)) {
						this.log.warn('Run heartbeat failed', {
							runId,
							error: err instanceof Error ? err.message : String(err),
						});
					}
				}
			};
			// The step-boundary cancel check (see RunTurnOptions.checkCancel). Throttled from the claim,
			// whose read just saw no cancel, so a turn of many fast steps reads about once a second.
			let lastCancelCheck = startedAt;
			// Why the turn stops, for a tool call skipped after an abort; undefined while not aborted.
			const stopReason = (): string | undefined =>
				abortCause === 'cancelled'
					? 'Run cancelled'
					: abortCause === 'timeout'
						? 'Run exceeded its timeoutMinutes'
						: abortCause === 'lost'
							? 'Run stopped'
							: undefined;
			const checkCancel = async (): Promise<string | undefined> => {
				if (controller.signal.aborted || Date.now() - lastCancelCheck < RUN_CANCEL_CHECK_MS)
					return stopReason();
				lastCancelCheck = Date.now();
				try {
					const current = await runs.get({ runId }, { consistentRead: true });
					if (
						!current ||
						current.attempt !== attempt ||
						current.status !== 'running' ||
						current.claimId !== claimId
					)
						abort('lost');
					else if (current.cancelRequested) abort('cancelled');
				} catch (err) {
					// The heartbeat reads the record again; a failed check must not fail the turn.
					this.log.warn('Run cancel check failed', {
						runId,
						error: err instanceof Error ? err.message : String(err),
					});
				}
				return stopReason();
			};
			// A cancelRun() in this process aborts the turn at once (see localRuns).
			localRuns.set(runId, { claimId, abort: () => abort('cancelled') });
			// A chain of timeouts, not an interval, so a slow write never overlaps the next beat.
			const schedule = (): void => {
				timer = setTimeout(() => {
					void beat().finally(() => {
						if (!finished) schedule();
					});
				}, config.heartbeatMs);
				timer.unref?.();
			};
			schedule();
			if (claimed.deadlineAt !== undefined) {
				deadlineTimer = setTimeout(() => abort('timeout'), Math.max(0, claimed.deadlineAt - Date.now()));
				deadlineTimer.unref?.();
			}

			let outcome: TurnOutcome | undefined;
			let failure: unknown;
			try {
				// Written with the step by resolveRun() or the expiry: a step without them cannot resume.
				if (step > 1 && !resumeWith?.length)
					throw new Error(`Run step ${step} has no approvals to resume with.`);
				outcome = await this.runAgent(
					message,
					undefined,
					`run/${runId}`,
					RUN_PRINCIPAL,
					{},
					step > 1 ? resumeWith : undefined,
					context,
					undefined,
					{
						// Every run has a session, since an approval pauses the turn in it: the sessionKey's,
						// or one of this attempt alone (deleted when the attempt ends, see discardRunSession).
						sessionId: this.runTurnSessionId(claimed),
						signal: controller.signal,
						structuredOutputSchema: this.config.runs?.outputSchema,
						checkCancel,
					},
				);
			} catch (err) {
				failure = err;
			}
			// Heartbeats keep running until the final write (the finally stops them): `runs.checkOutput`
			// and the result upload run first, and a slow one must not get a finished run recorded lost.
			// A late abort() from a beat is harmless, as the outcome below no longer depends on it once
			// `abortCause` is read here.
			const turnAbortCause = abortCause;
			clearTimeout(deadlineTimer);

			const endedAt = Date.now();
			let patch: Partial<RunRecord>;
			if (turnAbortCause === 'lost') {
				// getRun() already recorded this attempt as lost; its record stands.
				this.log.warn('Run aborted: its record is no longer running', { runId, attempt });
				return;
			} else if (turnAbortCause === 'cancelled' && (failure !== undefined || outcome?.kind === 'cancelled')) {
				patch = { status: 'cancelled', cause: 'cancelled', retryable: false, endedAt };
			} else if (turnAbortCause === 'timeout' && (failure !== undefined || outcome?.kind === 'cancelled')) {
				patch = {
					status: 'stopped',
					cause: 'timeout',
					retryable: false,
					error: 'Run exceeded its timeoutMinutes.',
					endedAt,
				};
			} else if (failure !== undefined || !outcome) {
				const { StructuredOutputError } = await loadStrands();
				const { cause, error, errorName } = this.runFailure(failure, StructuredOutputError);
				this.log.error('Run failed', {
					runId,
					error: failure instanceof Error ? failure.message : String(failure),
					...errorCauseShape(failure),
				});
				patch = { status: 'failed', cause, error, errorName, retryable: false, endedAt };
			} else if (outcome.kind === 'capped') {
				// A cap is a limit the caller set, like timeoutMinutes, not a fault: 'stopped', as a timeout.
				patch = {
					status: 'stopped',
					cause: 'budget',
					error: outcome.reason,
					retryable: false,
					usage: outcome.usage,
					endedAt,
				};
			} else if (outcome.kind === 'interrupt') {
				// The turn paused on approval requests: the run waits for resolveRun() (or the expiry).
				// It holds no claim and sends no heartbeat while it waits.
				patch =
					outcome.interrupts.length > MAX_PENDING_APPROVALS
						? {
								status: 'failed',
								cause: 'interrupt',
								error: `The turn asked for more than ${MAX_PENDING_APPROVALS} approvals at once.`,
								retryable: false,
								usage: outcome.usage,
								endedAt,
							}
						: {
								status: 'waiting',
								waitingSince: endedAt,
								pendingApprovals: outcome.interrupts.map((i) =>
									toPendingApproval(i, endedAt + config.approvalExpiresMs),
								),
								usage: outcome.usage,
								claimId: undefined,
								heartbeatAt: undefined,
							};
			} else if (outcome.kind === 'cancelled') {
				// Cancelled without an abort of ours: only a cap does that, and it reports 'capped'.
				patch = { status: 'failed', cause: 'error', error: 'Internal error', retryable: false, endedAt };
			} else {
				// The turn finished, so it records its real outcome even when a cancel was requested
				// after the runner's last check: the work is done, and `cancelRequested` stays set.
				// `runs.checkOutput` decides whether that outcome is a success.
				const outputFailure = await this.checkRunOutput(outcome.structuredOutput, { runId, attempt, context });
				const resultRef = runResultKey(runId, attempt);
				let stored = true;
				try {
					// Stored for a rejected output too, so getRun() shows what the run produced.
					await this.sessionBucket.put(
						resultRef,
						JSON.stringify({ text: outcome.text, output: outcome.structuredOutput, usage: outcome.usage }),
						{ contentType: 'application/json' },
					);
				} catch (err) {
					// The turn ran, so its tools ran: record a final, non-retryable failure rather than let
					// the run be recorded lost (retryable), where a resubmit would run the tools again.
					stored = false;
					this.log.error('Run result could not be stored', {
						runId,
						attempt,
						error: err instanceof Error ? err.message : String(err),
						...errorCauseShape(err),
					});
				}
				patch = !stored
					? {
							status: 'failed',
							cause: 'error',
							error: 'The run finished, but its result could not be stored.',
							retryable: false,
							usage: outcome.usage,
							endedAt,
						}
					: outputFailure === undefined
						? { status: 'succeeded', resultRef, usage: outcome.usage, endedAt }
						: {
								status: 'failed',
								cause: 'output',
								error: outputFailure,
								retryable: false,
								resultRef,
								usage: outcome.usage,
								endedAt,
							};
			}
			const written = await this.finishRun(runId, (current) =>
				current.status === 'running' && current.attempt === attempt && current.claimId === claimId
					? // A continued step's turn reports only its own tokens: add the earlier steps'.
						patch.usage && step > 1
						? { ...patch, usage: addUsage(current.usage, patch.usage) }
						: patch
					: null,
			);
			if (!written) {
				this.log.warn('Run outcome not recorded: the record changed meanwhile', {
					runId,
					attempt,
					outcome: patch.status,
				});
			} else if (patch.status === 'waiting') {
				await this.notifyWaiting(runId);
			} else {
				await this.discardRunSession(claimed);
			}
		} catch (err) {
			this.log.error('Run bookkeeping failed', {
				runId,
				attempt,
				error: err instanceof Error ? err.message : String(err),
				...errorCauseShape(err),
			});
		} finally {
			finished = true;
			clearTimeout(timer);
			clearTimeout(deadlineTimer);
			// Only our own entry: a later attempt of the same run may have registered its own since.
			if (localRuns.get(runId)?.claimId === claimId) localRuns.delete(runId);
		}
	}

	/**
	 * Apply `runs.checkOutput` to a finished turn's output. Returns the `error` to fail the run with
	 * (cause `'output'`), or undefined when the run succeeds. A throw is logged and failed with a
	 * generic message, so nothing of the thrown error reaches the run record.
	 */
	private async checkRunOutput(
		output: unknown,
		run: { runId: string; attempt: number; context: TContext | undefined },
	): Promise<string | undefined> {
		const check = this.config.runs?.checkOutput;
		if (!check) return undefined;
		let message: string;
		try {
			const verdict: unknown = await check.call(this.config.runs, output, run);
			// Read inside the try: a getter or Proxy on the verdict can throw too.
			if (verdict === undefined || verdict === null || typeof verdict !== 'object' || !('failed' in verdict))
				return undefined;
			// Typed as a string, but checked: a JavaScript caller can return anything.
			const failed: unknown = verdict.failed;
			message =
				typeof failed === 'string' && failed.length > 0 ? failed : 'runs.checkOutput rejected the output.';
		} catch (err) {
			this.log.error('runs.checkOutput threw', {
				runId: run.runId,
				error: err instanceof Error ? err.message : String(err),
				...errorCauseShape(err),
			});
			return 'runs.checkOutput failed.';
		}
		return message.length > MAX_OUTPUT_ERROR_LENGTH ? `${message.slice(0, MAX_OUTPUT_ERROR_LENGTH - 1)}…` : message;
	}

	/**
	 * The runner's final write: {@link transitionRun} with `decide`, tried again with backoff
	 * ({@link FINAL_WRITE_BACKOFF_MS}, 10 tries, about 21 s) after a storage error or after losing
	 * every conditional retry to concurrent writers. A finished run left `running` would later be
	 * recorded lost, with its result orphaned. Stops at once when `decide` declines the current
	 * record (it is gone, final, or under another claim). Returns whether the outcome was written.
	 */
	private async finishRun(
		runId: string,
		decide: (current: RunRecord) => Partial<RunRecord> | null,
	): Promise<boolean> {
		for (let i = 0; ; i++) {
			try {
				const { record, written } = await this.transitionRun(runId, decide);
				if (written) return true;
				if (!record || decide(record) === null) return false;
			} catch (err) {
				this.log.warn('Run outcome write failed', {
					runId,
					try: i + 1,
					error: err instanceof Error ? err.message : String(err),
				});
			}
			const delay = FINAL_WRITE_BACKOFF_MS[i];
			if (delay === undefined) return false;
			await new Promise((resolve) => setTimeout(resolve, delay));
		}
	}

	/** Persist one message under its `{ conversationId, messageId }` key. A no-op without persistence. */
	private async saveMessage(record: z.infer<typeof messageSchema>): Promise<void> {
		if (!this.messages) return;
		await this.messages.put({ conversationId: record.conversationId, messageId: record.messageId }, record);
	}
}
