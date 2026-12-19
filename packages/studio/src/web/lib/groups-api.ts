import type {
  DeleteGroupOffsetsRequest,
  DeleteGroupOffsetsResponse,
  GroupDetailResponse,
  GroupListResponse,
  GroupSummaryListResponse,
  RemoveGroupMembersRequest,
  RemoveGroupMembersResponse,
  ResetGroupOffsetsRequest,
  ResetGroupOffsetsResponse,
  ShareGroupDetailResponse,
  ShareGroupListResponse,
  StreamsGroupDetailResponse,
  StreamsGroupListResponse,
} from '../../shared/contracts/group';
import { withAuthHeaders } from './auth';
import { assertOk } from './api';
import { apiUrl } from './base-path';

export const groupQueryKeys = {
  all: ['groups'] as const,
  list: () => [...groupQueryKeys.all, 'list'] as const,
  summaries: () => [...groupQueryKeys.all, 'summaries'] as const,
  detail: (groupId: string) => [...groupQueryKeys.all, 'detail', groupId] as const,
};

export const shareGroupQueryKeys = {
  all: ['share-groups'] as const,
  list: () => [...shareGroupQueryKeys.all, 'list'] as const,
  detail: (groupId: string) => [...shareGroupQueryKeys.all, 'detail', groupId] as const,
};

export const streamsGroupQueryKeys = {
  all: ['streams-groups'] as const,
  list: () => [...streamsGroupQueryKeys.all, 'list'] as const,
  detail: (groupId: string) => [...streamsGroupQueryKeys.all, 'detail', groupId] as const,
};

async function parseJsonOrThrow<T>(res: Response, what: string): Promise<T> {
  await assertOk(res, what);
  return (await res.json()) as T;
}

export async function listGroups(): Promise<GroupListResponse> {
  const res = await fetch(apiUrl('/api/groups'), { headers: withAuthHeaders() });
  return parseJsonOrThrow(res, 'GET /api/groups');
}

/** The consumer groups with state, assigner, member count and total lag — heavier than {@link listGroups}, so only the pages that show those figures ask for it. */
export async function listGroupSummaries(): Promise<GroupSummaryListResponse> {
  const res = await fetch(apiUrl('/api/groups?summary=true'), { headers: withAuthHeaders() });
  return parseJsonOrThrow(res, 'GET /api/groups?summary=true');
}

export async function getGroup(groupId: string): Promise<GroupDetailResponse> {
  const res = await fetch(apiUrl(`/api/groups/${encodeURIComponent(groupId)}`), { headers: withAuthHeaders() });
  return parseJsonOrThrow(res, 'GET /api/groups/:id');
}

export async function resetGroupOffsets(
  groupId: string,
  input: ResetGroupOffsetsRequest,
): Promise<ResetGroupOffsetsResponse> {
  const res = await fetch(apiUrl(`/api/groups/${encodeURIComponent(groupId)}/offsets/reset`), {
    method: 'POST',
    headers: withAuthHeaders({ 'content-type': 'application/json' }),
    body: JSON.stringify(input),
  });
  return parseJsonOrThrow(res, 'POST /api/groups/:id/offsets/reset');
}

export async function deleteGroupOffsets(
  groupId: string,
  input: DeleteGroupOffsetsRequest,
): Promise<DeleteGroupOffsetsResponse> {
  const res = await fetch(apiUrl(`/api/groups/${encodeURIComponent(groupId)}/offsets`), {
    method: 'DELETE',
    headers: withAuthHeaders({ 'content-type': 'application/json' }),
    body: JSON.stringify(input),
  });
  return parseJsonOrThrow(res, 'DELETE /api/groups/:id/offsets');
}

export async function removeGroupMembers(
  groupId: string,
  input: RemoveGroupMembersRequest,
): Promise<RemoveGroupMembersResponse> {
  const res = await fetch(apiUrl(`/api/groups/${encodeURIComponent(groupId)}/members/remove`), {
    method: 'POST',
    headers: withAuthHeaders({ 'content-type': 'application/json' }),
    body: JSON.stringify(input),
  });
  return parseJsonOrThrow(res, 'POST /api/groups/:id/members/remove');
}

export async function deleteGroup(groupId: string): Promise<void> {
  const res = await fetch(apiUrl(`/api/groups/${encodeURIComponent(groupId)}`), {
    method: 'DELETE',
    headers: withAuthHeaders(),
  });
  await assertOk(res, 'DELETE /api/groups/:id');
}

export async function listShareGroups(): Promise<ShareGroupListResponse> {
  const res = await fetch(apiUrl('/api/share-groups'), { headers: withAuthHeaders() });
  return parseJsonOrThrow(res, 'GET /api/share-groups');
}

export async function getShareGroup(groupId: string): Promise<ShareGroupDetailResponse> {
  const res = await fetch(apiUrl(`/api/share-groups/${encodeURIComponent(groupId)}`), { headers: withAuthHeaders() });
  return parseJsonOrThrow(res, 'GET /api/share-groups/:id');
}

export async function listStreamsGroups(): Promise<StreamsGroupListResponse> {
  const res = await fetch(apiUrl('/api/streams-groups'), { headers: withAuthHeaders() });
  return parseJsonOrThrow(res, 'GET /api/streams-groups');
}

export async function getStreamsGroup(groupId: string): Promise<StreamsGroupDetailResponse> {
  const res = await fetch(apiUrl(`/api/streams-groups/${encodeURIComponent(groupId)}`), { headers: withAuthHeaders() });
  return parseJsonOrThrow(res, 'GET /api/streams-groups/:id');
}
