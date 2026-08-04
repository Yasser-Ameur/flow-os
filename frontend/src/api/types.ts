export type Role = 'viewer' | 'operator' | 'admin'

export type Permission =
  | 'workflow.read'
  | 'workflow.write'
  | 'workflow.execute'
  | 'workflow.delete'
  | 'execution.read'
  | 'credential.read'
  | 'credential.write'
  | 'user.manage'
  | 'role.manage'
  | 'audit.read'
  | 'system.read'

export interface User {
  id: string
  email: string
  roles: Role[]
}

export interface TokenRead {
  token: string
  token_type: 'bearer'
  user: User
}

export interface OAuth2TokenRead {
  access_token: string
  token_type: 'bearer'
}

export interface WorkflowSummary {
  id: string
  name: string
  version: number
}

export interface NodeModel {
  id: string
  node_type: string
  name: string
  config: Record<string, unknown>
}

export interface EdgeModel {
  id: string
  source: string
  target: string
  condition: string | null
  data_key: string | null
}

export interface WorkflowCreate {
  name: string
  description?: string | null
  nodes: NodeModel[]
  edges: EdgeModel[]
  webhook_secret?: string | null
}

export interface WorkflowRead {
  id: string
  name: string
  version: number
  description: string | null
  nodes: NodeModel[]
  edges: EdgeModel[]
  webhook_enabled: boolean
}

export interface ErrorRead {
  kind: string
  message: string
  node_id: string | null
  attempt: number | null
}

export interface ExecutionRead {
  execution_id: string
  workflow_id: string
  status: string
  started_at: string
  finished_at: string | null
  error: ErrorRead | null
}

export interface RunRead {
  job_id: string
  workflow_id: string
  execution_id: string
  status: 'queued'
}

export interface CredentialSummary {
  credential_id: string
  name: string
  credential_type: string
}

export interface CredentialCreate {
  name: string
  credential_type: string
  payload: Record<string, string>
}

export interface CredentialRead {
  credential_id: string
  name: string
  credential_type: string
  payload: Record<string, string>
  created_at: string
  updated_at: string
}

export interface NodeManifestRead {
  node_type: string
  display_name: string
  description: string
  category: string
  icon: string
  version: string
  input_keys: string[]
  output_keys: string[]
  config_schema: Record<string, unknown>
}

export interface AuditEventRead {
  audit_id: string
  actor_id: string | null
  action: string
  resource_type: string
  resource_id: string | null
  outcome: string
  detail: Record<string, unknown>
  created_at: string
}

export interface ValidationIssue {
  severity?: string
  code?: string
  message: string
  node_id?: string | null
  edge_id?: string | null
}

export interface ExecutionSnapshot {
  execution_id: string
  workflow_id: string
  status: string
  started_at: string
  finished_at: string | null
  error: ErrorRead | null
}

export interface ExecutionEvent {
  kind: string
  execution_id: string
  workflow_id: string
  timestamp: string
  node_id: string | null
  attempt: number | null
  error: ErrorRead | null
  output: unknown
}

export type StreamFrame =
  | { type: 'snapshot'; state: ExecutionSnapshot }
  | { type: 'event'; event: ExecutionEvent }
  | { type: 'error'; message: string }
