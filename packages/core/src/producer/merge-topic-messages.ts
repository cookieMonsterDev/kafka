import type { Message, TopicMessages } from './types';

/**
 * Merges entries that name the same topic into one, keeping topics in first-seen order and messages
 * in order. Always returns new message arrays, so later changes to the caller's arrays don't reach
 * records that wait to be sent.
 */
export function mergeTopicMessages(topicMessages: readonly TopicMessages[]): TopicMessages[] {
  const [onlyTopic] = topicMessages;
  if (topicMessages.length === 1 && onlyTopic) return [{ topic: onlyTopic.topic, messages: [...onlyTopic.messages] }];
  return mergeTopicMessageLists([topicMessages]);
}

/**
 * {@link mergeTopicMessages} over several lists in turn, such as the calls one Produce request
 * merges, without first joining them into one list.
 */
export function mergeTopicMessageLists(lists: readonly (readonly TopicMessages[])[]): TopicMessages[] {
  const merged: TopicMessages[] = [];
  const messagesByTopic = new Map<string, Message[]>();
  for (const topicMessages of lists) {
    for (const { topic, messages } of topicMessages) {
      const current = messagesByTopic.get(topic);
      if (current) {
        // A loop, not push(...messages), which overflows the stack on a very large array.
        for (const message of messages) current.push(message);
      } else {
        const copy = messages.slice();
        messagesByTopic.set(topic, copy);
        merged.push({ topic, messages: copy });
      }
    }
  }
  return merged;
}
