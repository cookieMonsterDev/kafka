// @vitest-environment happy-dom
import { createElement, useState } from 'react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { cleanup, render, screen } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { afterEach, describe, expect, it } from 'vitest';
import { topicQueryKeys } from '../../lib/topics-api';
import { TopicMultiSelect } from './topic-multi-select';

afterEach(() => cleanup());

function renderPicker(initial: readonly string[] = [], max = 2) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: Infinity } } });
  client.setQueryData(topicQueryKeys.list(), {
    topics: ['audit', 'orders', 'payments'].map((name) => ({ name, partitionCount: 1, replicationFactor: 1 })),
  });
  let current = initial;
  function Harness() {
    const [value, setValue] = useState(initial);
    current = value;
    return createElement(TopicMultiSelect, { label: 'Topics', value, onChange: setValue, max });
  }
  render(createElement(QueryClientProvider, { client }, createElement(Harness)));
  return { value: () => current };
}

describe('TopicMultiSelect', () => {
  it('picks topics from the cluster list and stops at the maximum', async () => {
    const user = userEvent.setup();
    const picker = renderPicker();

    await user.click(screen.getByRole('button', { name: 'Choose topics' }));
    await user.click(screen.getByRole('checkbox', { name: 'orders' }));
    await user.click(screen.getByRole('checkbox', { name: 'payments' }));

    expect(picker.value()).toEqual(['orders', 'payments']);
    expect(screen.getByRole('checkbox', { name: 'audit' }).hasAttribute('disabled')).toBe(true);
    expect(screen.getByText('2 of 2')).toBeDefined();
  });

  it('filters the list and removes a topic with its chip button', async () => {
    const user = userEvent.setup();
    const picker = renderPicker(['gone-topic', 'orders'], 8);

    await user.click(screen.getByRole('button', { name: 'Remove gone-topic' }));
    expect(picker.value()).toEqual(['orders']);

    await user.click(screen.getByRole('button', { name: 'Add topic' }));
    await user.type(screen.getByRole('searchbox', { name: 'Filter topics' }), 'pay');
    expect(screen.getAllByRole('checkbox').map((box) => box.closest('label')?.textContent)).toEqual(['payments']);
  });
});
