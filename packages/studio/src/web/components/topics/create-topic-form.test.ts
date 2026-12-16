// @vitest-environment happy-dom
import { createElement } from 'react';
import { cleanup, render, screen, waitFor } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { CreateTopicForm } from './create-topic-form';

afterEach(() => cleanup());

function renderForm() {
  const onSubmit = vi.fn();
  render(createElement(CreateTopicForm, { onSubmit, onCancel: () => {} }));
  return {
    onSubmit,
    topicInput: screen.getByRole('textbox', { name: 'Topic name' }),
    partitionsInput: screen.getByRole('spinbutton', { name: 'Partitions' }),
    submitButton: screen.getByRole('button', { name: 'Create topic' }),
  };
}

describe('CreateTopicForm validation', () => {
  it('does not show an error while the first value is still being typed', async () => {
    const user = userEvent.setup();
    const { topicInput, submitButton } = renderForm();

    await user.type(topicInput, 'o{Backspace}');

    expect(topicInput.getAttribute('aria-invalid')).toBe('false');
    expect(document.getElementById('topic-error')?.textContent).toBe('');
    expect(submitButton).toHaveProperty('disabled', false);
  });

  it('shows one linked, non-alert message on blur, then revalidates on change', async () => {
    const user = userEvent.setup();
    const { topicInput } = renderForm();

    await user.click(topicInput);
    await user.tab();

    const error = screen.getByText('topic name is required');
    expect(error.id).toBe('topic-error');
    expect(screen.queryByRole('alert')).toBeNull();
    expect(topicInput.getAttribute('aria-invalid')).toBe('true');
    expect(topicInput.getAttribute('aria-describedby')).toBe('topic-error');

    await user.type(topicInput, 'orders');

    expect(screen.queryByText('topic name is required')).toBeNull();
    expect(topicInput.getAttribute('aria-invalid')).toBe('false');
    expect(topicInput.getAttribute('aria-describedby')).toBeNull();
  });

  it('keeps submit enabled and focuses the first invalid field on submit', async () => {
    const user = userEvent.setup();
    const { onSubmit, topicInput, partitionsInput, submitButton } = renderForm();

    await user.type(partitionsInput, '0');
    await user.click(submitButton);

    expect(onSubmit).not.toHaveBeenCalled();
    expect(submitButton).toHaveProperty('disabled', false);
    await waitFor(() => expect(document.activeElement).toBe(topicInput));
    expect(screen.getByText('topic name is required')).toBeTruthy();
    expect(screen.getByText('must be a positive integer')).toBeTruthy();

    await user.type(topicInput, 'orders');
    await user.click(submitButton);

    expect(onSubmit).not.toHaveBeenCalled();
    await waitFor(() => expect(document.activeElement).toBe(partitionsInput));
  });

  it('focuses the earliest invalid field when Enter submits while a later field already shows an error', async () => {
    const user = userEvent.setup();
    const { onSubmit, topicInput, partitionsInput } = renderForm();
    const replicationInput = screen.getByRole('spinbutton', { name: 'Replication factor' });

    await user.type(topicInput, 'orders');
    await user.click(replicationInput);
    await user.type(replicationInput, '0');
    await user.click(partitionsInput);
    await user.type(partitionsInput, '0{Enter}');

    expect(onSubmit).not.toHaveBeenCalled();
    expect(screen.getAllByText('must be a positive integer')).toHaveLength(2);
    await waitFor(() => expect(document.activeElement).toBe(partitionsInput));
  });

  it('submits valid values', async () => {
    const user = userEvent.setup();
    const { onSubmit, topicInput, partitionsInput, submitButton } = renderForm();

    await user.type(topicInput, 'orders');
    await user.type(partitionsInput, '3');
    await user.click(submitButton);

    expect(onSubmit).toHaveBeenCalledWith({ topic: 'orders', numPartitions: 3 });
  });
});
