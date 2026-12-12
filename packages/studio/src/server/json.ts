import type { IncomingMessage } from 'node:http';
import { UnknownProfileError } from './kafka/connection';
import { hasErrorName } from './kafka/has-error-name';
import {
  isGroupIdNotFoundError,
  isNonEmptyGroupError,
  isTopicAlreadyExistsError,
  isUnknownTopicOrPartitionError,
} from './kafka/protocol-error';

/** `JSON.stringify` that renders a `bigint` (every Kafka offset, in every route) as its decimal string instead of throwing. */
export function stringifyJson(value: unknown): string {
  return JSON.stringify(value, (_key: string, val: unknown) => (typeof val === 'bigint' ? val.toString() : val));
}

const DEFAULT_MAX_BODY_BYTES = 1_000_000;

export class RequestBodyTooLargeError extends Error {
  override readonly name = 'RequestBodyTooLargeError';

  constructor(limit: number) {
    super(`request body exceeds ${String(limit)} bytes`);
  }
}

export class InvalidJsonBodyError extends Error {
  override readonly name = 'InvalidJsonBodyError';

  constructor(cause: unknown) {
    super(`request body is not valid JSON: ${cause instanceof Error ? cause.message : String(cause)}`);
  }
}

/**
 * Reads and parses a request body as JSON, capped at `limit` bytes so a client can't exhaust
 * memory with an unbounded body. An empty body parses as `undefined`, not an error — a route that
 * requires a body still has to check for that itself.
 */
export function readJsonBody(req: IncomingMessage, limit = DEFAULT_MAX_BODY_BYTES): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let bytes = 0;

    req.on('data', (chunk: Buffer) => {
      bytes += chunk.length;
      if (bytes > limit) {
        req.destroy();
        reject(new RequestBodyTooLargeError(limit));
        return;
      }
      chunks.push(chunk);
    });

    req.on('end', () => {
      const raw = Buffer.concat(chunks).toString('utf8').trim();
      if (raw.length === 0) {
        resolve(undefined);
        return;
      }
      try {
        resolve(JSON.parse(raw));
      } catch (error) {
        reject(new InvalidJsonBodyError(error));
      }
    });

    req.on('error', reject);
  });
}

/**
 * Thrown by a handler to answer with a specific status and error envelope, the same one
 * `sendError` would write. For code that can't reach the response itself, such as a stream source
 * shared by a `GET` route and a stream channel subscription.
 */
export class HttpError extends Error {
  override readonly name = 'HttpError';
  readonly status: number;
  readonly code: string;
  readonly details: unknown;

  constructor(status: number, code: string, message: string, details?: unknown) {
    super(message);
    this.status = status;
    this.code = code;
    this.details = details;
  }
}

export interface MappedApiError {
  readonly status: number;
  readonly code: string;
  readonly message: string;
  readonly details?: unknown;
}

function messageOf(error: unknown, fallback: string): string {
  return error instanceof Error ? error.message : fallback;
}

/**
 * Maps an error thrown while handling a request to the status and error envelope it should
 * produce. Only the small set of errors a route already knows how to name more specifically is
 * recognized here — everything else still becomes a `500 internal_error`, matching the previous,
 * un-mapped behavior.
 */
export function mapErrorToApiError(error: unknown): MappedApiError {
  if (error instanceof HttpError) {
    return error.details === undefined
      ? { status: error.status, code: error.code, message: error.message }
      : { status: error.status, code: error.code, message: error.message, details: error.details };
  }

  if (error instanceof RequestBodyTooLargeError || error instanceof InvalidJsonBodyError) {
    return { status: 400, code: 'bad_request', message: messageOf(error, 'invalid request body') };
  }

  if (error instanceof UnknownProfileError) {
    return {
      status: 404,
      code: 'unknown_profile',
      message: error.message,
      details: { available: error.available },
    };
  }

  if (hasErrorName(error, 'KafkaConfigError') || hasErrorName(error, 'KafkaConfigRequiresAsyncError')) {
    return { status: 500, code: 'config_error', message: messageOf(error, 'invalid kafka config') };
  }

  if (isUnknownTopicOrPartitionError(error)) {
    return { status: 404, code: 'unknown_topic', message: messageOf(error, 'topic not found') };
  }
  if (isTopicAlreadyExistsError(error)) {
    return { status: 409, code: 'topic_already_exists', message: messageOf(error, 'topic already exists') };
  }
  if (isGroupIdNotFoundError(error)) {
    return { status: 404, code: 'unknown_group', message: messageOf(error, 'group not found') };
  }
  if (isNonEmptyGroupError(error)) {
    return { status: 409, code: 'group_not_empty', message: messageOf(error, 'group still has active members') };
  }

  return { status: 500, code: 'internal_error', message: messageOf(error, 'unexpected error') };
}
