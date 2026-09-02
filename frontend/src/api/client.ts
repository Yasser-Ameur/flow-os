import type {
  AuditEventRead,
  CredentialCreate,
  CredentialRead,
  CredentialSummary,
  ExecutionRead,
  NodeManifestRead,
  OAuth2AuthorizeRead,
  OAuth2TokenRead,
  Plugin,
  RunRead,
  Schedule,
  ScheduleCreate,
  ScheduleUpdate,
  StreamFrame,
  TokenRead,
  User,
  WorkflowCreate,
  WorkflowRead,
  WorkflowSummary,
  WorkflowUpdate,
} from './types'

const BASE_URL = import.meta.env.VITE_API_BASE_URL ?? ''

export class ApiError extends Error {
  readonly status: number
  readonly detail: unknown

  constructor(status: number, message: string, detail?: unknown) {
    super(message)
    this.name = 'ApiError'
    this.status = status
    this.detail = detail
  }
}

let tokenProvider: () => string | null = () => null
let onUnauthorized: (() => void) | null = null

export function setTokenProvider(provider: () => string | null): void {
  tokenProvider = provider
}

export function setUnauthorizedHandler(handler: () => void): void {
  onUnauthorized = handler
}

function statusMessage(status: number): string {
  switch (status) {
    case 401:
      return 'invalid or expired credentials'
    case 403:
      return 'you do not have permission to do that'
    case 404:
      return 'resource not found'
    case 409:
      return 'the request conflicts with the current state'
    case 412:
      return 'this resource changed since it was loaded'
    case 422:
      return 'the request could not be validated'
    default:
      return `request failed (HTTP ${status})`
  }
}

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  const headers = new Headers(init.headers)
  headers.set('Accept', 'application/json')
  const token = tokenProvider()
  if (token) {
    headers.set('Authorization', `Bearer ${token}`)
  }
  const body = init.body
  if (body !== undefined && !(body instanceof FormData) && typeof body === 'string') {
    headers.set('Content-Type', 'application/json')
  }

  let response: Response
  try {
    response = await fetch(`${BASE_URL}${path}`, { ...init, headers })
  } catch {
    throw new ApiError(0, 'cannot reach the server')
  }

  if (response.status === 401) {
    onUnauthorized?.()
  }

  if (!response.ok) {
    let message = statusMessage(response.status)
    let detail: unknown = undefined
    const contentType = response.headers.get('content-type') ?? ''
    if (contentType.includes('application/json')) {
      try {
        const payload = (await response.json()) as { detail?: unknown; message?: string }
        detail = payload.detail
        if (typeof payload.message === 'string') {
          message = payload.message
        } else if (typeof payload.detail === 'string') {
          message = payload.detail
        }
      } catch {
        // fall back to the generic message
      }
    }
    throw new ApiError(response.status, message, detail)
  }

  if (response.status === 204) {
    return undefined as T
  }
  return (await response.json()) as T
}

export function executionStreamUrl(executionId: string): string {
  const protocol = window.location.protocol === 'https:' ? 'wss' : 'ws'
  return `${protocol}://${window.location.host}${BASE_URL}/ws/executions/${executionId}`
}

function openExecutionStream(executionId: string, token: string): WebSocket {
  const url = new URL(executionStreamUrl(executionId))
  url.searchParams.set('token', token)
  return new WebSocket(url)
}

export const api = {
  login: (email: string, password: string) =>
    request<TokenRead>('/auth/login', {
      method: 'POST',
      body: JSON.stringify({ email, password }),
    }),

  oauth2Token: (email: string, password: string) => {
    const form = new FormData()
    form.set('username', email)
    form.set('password', password)
    return request<OAuth2TokenRead>('/auth/token', { method: 'POST', body: form })
  },

  bootstrap: (email: string, password: string) =>
    request<User>('/auth/bootstrap', {
      method: 'POST',
      body: JSON.stringify({ email, password }),
    }),

  createUser: (email: string, password: string, roles: string[]) =>
    request<User>('/auth/users', {
      method: 'POST',
      body: JSON.stringify({ email, password, roles }),
    }),

  listUsers: () => request<User[]>('/auth/users'),

  me: () => request<User>('/auth/me'),

  listWorkflows: () => request<WorkflowSummary[]>('/workflows'),

  createWorkflow: (body: WorkflowCreate) =>
    request<WorkflowRead>('/workflows', { method: 'POST', body: JSON.stringify(body) }),

  getWorkflow: (workflowId: string) => request<WorkflowRead>(`/workflows/${workflowId}`),

  updateWorkflow: (workflowId: string, body: WorkflowUpdate) =>
    request<WorkflowRead>(`/workflows/${workflowId}`, {
      method: 'PUT',
      body: JSON.stringify(body),
    }),

  deleteWorkflow: (workflowId: string) =>
    request<void>(`/workflows/${workflowId}`, { method: 'DELETE' }),

  listWorkflowExecutions: (workflowId: string) =>
    request<ExecutionRead[]>(`/workflows/${workflowId}/executions`),

  triggerRun: (workflowId: string, payload: Record<string, unknown> = {}, options?: { resume_from?: string }) =>
    request<RunRead>(`/workflows/${workflowId}/runs`, {
      method: 'POST',
      body: JSON.stringify({ payload, ...(options?.resume_from !== undefined ? { resume_from: options.resume_from } : {}) }),
    }),

  listExecutions: (workflowId?: string, parentExecutionId?: string) => {
    const params = new URLSearchParams()
    if (workflowId !== undefined) params.set('workflow_id', workflowId)
    if (parentExecutionId !== undefined) params.set('parent_execution_id', parentExecutionId)
    const query = params.toString()
    return request<ExecutionRead[]>(`/executions${query === '' ? '' : `?${query}`}`)
  },

  getExecution: (executionId: string) => request<ExecutionRead>(`/executions/${executionId}`),

  cancelExecution: (executionId: string) =>
    request<void>(`/executions/${executionId}/cancel`, { method: 'POST' }),

  resumeExecution: (executionId: string, payload: Record<string, unknown>) =>
    request<{ execution_id: string; job_id: string }>(`/executions/${executionId}/resume`, {
      method: 'POST',
      body: JSON.stringify({ payload }),
    }),

  listSchedules: (workflowId: string) => request<Schedule[]>(`/workflows/${workflowId}/schedules`),

  createSchedule: (workflowId: string, body: ScheduleCreate) =>
    request<Schedule>(`/workflows/${workflowId}/schedules`, { method: 'POST', body: JSON.stringify(body) }),

  getSchedule: (scheduleId: string) => request<Schedule>(`/schedules/${scheduleId}`),

  updateSchedule: (scheduleId: string, body: ScheduleUpdate) =>
    request<Schedule>(`/schedules/${scheduleId}`, { method: 'PUT', body: JSON.stringify(body) }),

  deleteSchedule: (scheduleId: string) =>
    request<void>(`/schedules/${scheduleId}`, { method: 'DELETE' }),

  listPlugins: () => request<Plugin[]>('/plugins'),

  listCredentials: () => request<CredentialSummary[]>('/credentials'),

  createCredential: (body: CredentialCreate) =>
    request<CredentialRead>('/credentials', { method: 'POST', body: JSON.stringify(body) }),

  getCredential: (credentialId: string) =>
    request<CredentialRead>(`/credentials/${credentialId}`),

  deleteCredential: (credentialId: string) =>
    request<void>(`/credentials/${credentialId}`, { method: 'DELETE' }),

  oauth2Authorize: (credentialId: string) =>
    request<OAuth2AuthorizeRead>(`/credentials/${credentialId}/oauth2/authorize`, { method: 'POST' }),

  listNodes: () => request<NodeManifestRead[]>('/nodes'),

  getNode: (nodeType: string) => request<NodeManifestRead>(`/nodes/${nodeType}`),

  listAudit: () => request<AuditEventRead[]>('/audit'),
}

export function streamExecution(
  executionId: string,
  token: string,
  onFrame: (frame: StreamFrame) => void,
  onClose: (code: number) => void,
): () => void {
  const socket = openExecutionStream(executionId, token)
  socket.onmessage = (event: MessageEvent<string>) => {
    try {
      onFrame(JSON.parse(event.data) as StreamFrame)
    } catch {
      // ignore malformed frames
    }
  }
  socket.onclose = (event) => onClose(event.code)
  return () => socket.close()
}
