import { useRef, useState } from 'react';
import { useForm, type AnyFieldApi } from '@tanstack/react-form';
import { z } from 'zod';
import { topicNameSchema } from '../../../shared/contracts/topic';
import { Button } from '../ui/button';
import { Input } from '../ui/input';

interface ConfigEntryRow {
  readonly id: string;
  readonly key: string;
  readonly value: string;
}

/** Empty (defer to the broker default) or a positive whole number — the string form of `z.number().int().positive()`. */
const optionalPositiveIntegerSchema = z
  .string()
  .refine((value) => value.trim() === '' || (/^\d+$/.test(value.trim()) && Number(value.trim()) > 0), {
    message: 'must be a positive integer',
  });

/** Form order, so a failed submit can focus the first invalid field. */
const VALIDATED_FIELD_NAMES = ['topic', 'numPartitions', 'replicationFactor'] as const;

/** First issue only: schemas order their checks most-relevant first. */
function firstErrorMessage(errors: readonly unknown[]): string | undefined {
  const [error] = errors;
  if (typeof error === 'string') return error;
  if (typeof error === 'object' && error !== null && 'message' in error) return String(error.message);
  return undefined;
}

/**
 * Always rendered, one line tall, so an error appearing on blur cannot shift the layout: in the centred
 * dialog, a press on Create topic or Cancel blurs the field, and a shift moves the button out from
 * under the pointer before the click lands.
 */
function FieldError({ field }: { readonly field: AnyFieldApi }) {
  return (
    <p id={`${field.name}-error`} className="min-h-5 text-sm text-destructive">
      {firstErrorMessage(field.state.meta.errors)}
    </p>
  );
}

function errorAriaProps(field: AnyFieldApi) {
  const isInvalid = firstErrorMessage(field.state.meta.errors) !== undefined;
  return {
    'aria-invalid': isInvalid,
    'aria-describedby': isInvalid ? `${field.name}-error` : undefined,
  };
}

export interface CreateTopicFormValues {
  readonly topic: string;
  readonly numPartitions?: number;
  readonly replicationFactor?: number;
  readonly configEntries?: Record<string, string>;
}

export interface CreateTopicFormProps {
  readonly onSubmit: (values: CreateTopicFormValues) => void;
  readonly onCancel: () => void;
  readonly pending?: boolean;
}

let nextRowId = 0;

/**
 * The core fields (name, partitions, replication factor) are validated with TanStack Form against
 * {@link topicNameSchema} — the same schema `POST /api/topics` validates the request body with, so
 * a topic name the form accepts is one the server will too. Config entries are plain local state:
 * a dynamic key/value list doesn't need form-library array plumbing to stay correct.
 *
 * Fields validate on blur and on submit, then on every change once visited or submitted, so errors
 * never appear while the user is still typing a first value. Submit stays enabled: an invalid submit
 * moves focus to the first invalid field, whose error is linked through `aria-describedby`.
 */
export function CreateTopicForm({ onSubmit, onCancel, pending = false }: CreateTopicFormProps) {
  const [configRows, setConfigRows] = useState<ConfigEntryRow[]>([]);
  const formRef = useRef<HTMLFormElement>(null);

  const form = useForm({
    defaultValues: { topic: '', numPartitions: '', replicationFactor: '' },
    onSubmit: ({ value }) => {
      const configEntries: Record<string, string> = {};
      for (const row of configRows) {
        const key = row.key.trim();
        if (key.length > 0) configEntries[key] = row.value;
      }
      onSubmit({
        topic: value.topic,
        ...(value.numPartitions.trim() !== '' ? { numPartitions: Number(value.numPartitions) } : {}),
        ...(value.replicationFactor.trim() !== '' ? { replicationFactor: Number(value.replicationFactor) } : {}),
        ...(Object.keys(configEntries).length > 0 ? { configEntries } : {}),
      });
    },
    onSubmitInvalid: () => {
      void focusFirstInvalidField();
    },
  });

  async function focusFirstInvalidField(): Promise<void> {
    // When a field already shows an error, the first submit stops before validating the rest, so
    // check them all here before choosing which one to focus.
    await form.validateAllFields('submit');
    const firstInvalidName = VALIDATED_FIELD_NAMES.find((name) => (form.getFieldMeta(name)?.errors.length ?? 0) > 0);
    if (firstInvalidName === undefined) return;
    const input = formRef.current?.elements.namedItem(firstInvalidName);
    if (input instanceof HTMLElement) input.focus();
  }

  // Validators are registered as `onBlur` only, and re-run under that same cause here, so one error
  // slot per field is always current — a separate `onChange` slot would leave a stale blur error behind.
  function handleFieldChange(field: AnyFieldApi, value: string): void {
    field.handleChange(value);
    const hasBeenVisited = field.state.meta.isBlurred || form.state.submissionAttempts > 0;
    if (hasBeenVisited) void field.validate('blur');
  }

  return (
    <form
      ref={formRef}
      noValidate
      onSubmit={(event) => {
        event.preventDefault();
        event.stopPropagation();
        void form.handleSubmit();
      }}
      className="flex flex-col gap-4"
    >
      <form.Field name="topic" validators={{ onBlur: topicNameSchema }}>
        {(field) => (
          <div className="flex flex-col gap-1.5">
            <label htmlFor={field.name} className="text-sm font-medium">
              Topic name
            </label>
            <Input
              id={field.name}
              name={field.name}
              value={field.state.value}
              onBlur={field.handleBlur}
              onChange={(event) => handleFieldChange(field, event.target.value)}
              {...errorAriaProps(field)}
              autoFocus
            />
            <FieldError field={field} />
          </div>
        )}
      </form.Field>

      <div className="grid grid-cols-2 gap-4">
        <form.Field name="numPartitions" validators={{ onBlur: optionalPositiveIntegerSchema }}>
          {(field) => (
            <div className="flex flex-col gap-1.5">
              <label htmlFor={field.name} className="text-sm font-medium">
                Partitions
              </label>
              <Input
                id={field.name}
                name={field.name}
                type="number"
                min={1}
                step={1}
                value={field.state.value}
                onBlur={field.handleBlur}
                onChange={(event) => handleFieldChange(field, event.target.value)}
                placeholder="broker default"
                {...errorAriaProps(field)}
              />
              <FieldError field={field} />
            </div>
          )}
        </form.Field>

        <form.Field name="replicationFactor" validators={{ onBlur: optionalPositiveIntegerSchema }}>
          {(field) => (
            <div className="flex flex-col gap-1.5">
              <label htmlFor={field.name} className="text-sm font-medium">
                Replication factor
              </label>
              <Input
                id={field.name}
                name={field.name}
                type="number"
                min={1}
                step={1}
                value={field.state.value}
                onBlur={field.handleBlur}
                onChange={(event) => handleFieldChange(field, event.target.value)}
                placeholder="broker default"
                {...errorAriaProps(field)}
              />
              <FieldError field={field} />
            </div>
          )}
        </form.Field>
      </div>

      <div className="flex flex-col gap-1.5">
        <div className="flex items-center justify-between">
          <span className="text-sm font-medium">Config overrides</span>
          <Button
            type="button"
            variant="outline"
            size="sm"
            onClick={() => {
              nextRowId += 1;
              setConfigRows((rows) => [...rows, { id: `row-${String(nextRowId)}`, key: '', value: '' }]);
            }}
          >
            Add entry
          </Button>
        </div>
        {configRows.map((row) => (
          <div key={row.id} className="flex items-center gap-2">
            <Input
              aria-label="config key"
              placeholder="retention.ms"
              value={row.key}
              onChange={(event) => {
                const key = event.target.value;
                setConfigRows((rows) => rows.map((r) => (r.id === row.id ? { ...r, key } : r)));
              }}
            />
            <Input
              aria-label="config value"
              placeholder="604800000"
              value={row.value}
              onChange={(event) => {
                const value = event.target.value;
                setConfigRows((rows) => rows.map((r) => (r.id === row.id ? { ...r, value } : r)));
              }}
            />
            <Button
              type="button"
              variant="ghost"
              size="icon"
              aria-label="remove config entry"
              onClick={() => setConfigRows((rows) => rows.filter((r) => r.id !== row.id))}
            >
              <svg
                className="size-4"
                viewBox="0 0 24 24"
                fill="none"
                stroke="currentColor"
                strokeWidth="2"
                aria-hidden="true"
              >
                <path d="M18 6 6 18" />
                <path d="m6 6 12 12" />
              </svg>
            </Button>
          </div>
        ))}
      </div>

      <div className="flex justify-end gap-2">
        <Button type="button" variant="outline" onClick={onCancel}>
          Cancel
        </Button>
        <Button type="submit" disabled={pending}>
          {pending ? 'Creating…' : 'Create topic'}
        </Button>
      </div>
    </form>
  );
}
