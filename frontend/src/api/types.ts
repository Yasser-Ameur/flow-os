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
  /** Defaults to `all` when omitted by an older deployment. */
  join_policy?: 'all' | 'any' | 'quorum'
  join_threshold?: number | null
}

export interface EdgeModel {
  id: string
  source: string
  target: string
  condition: string | null
  data_key: string | null
  input_key?: string | null
  aggregation?: 'list' | null
  /** A bounded feedback edge. Absent on older DAG-only deployments. */
  loop?: { max_iterations: number } | null
}

export interface WorkflowCreate {
  name: string
  description?: string | null
  nodes: NodeModel[]
  edges: EdgeModel[]
  webhook_secret?: string | null
  max_duration_seconds?: number | null
  /** The workflow to start automatically when this one fails; 422 if self-referencing or unknown. */
  error_workflow_id?: string | null
}

export interface WorkflowUpdate extends WorkflowCreate {
  /** Optimistic concurrency guard; older servers safely ignore this additive field. */
  expected_version: number
}

export interface WorkflowRead {
  id: string
  name: string
  version: number
  description: string | null
  nodes: NodeModel[]
  edges: EdgeModel[]
  webhook_enabled: boolean
  max_duration_seconds?: number | null
  /** The workflow started automatically when this one fails, or null/absent when none is set. */
  error_workflow_id?: string | null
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
  /** Immutable definition captured for this run; absent on legacy executions. */
  workflow_snapshot?: Record<string, unknown> | null
  workflow_version?: number | null
  /** How the run was started (manual, webhook, cron, resume, error); not modeled on every deployment. */
  trigger_kind?: string | null
  /**
   * Single-use bearer credential for POST .../resume via X-FlowOS-Resume-Token.
   * Populated only while status is paused and only for a caller holding
   * workflow.execute; null/absent otherwise.
   */
  resume_token?: string | null
  /** POST target to resume this execution, present under the same conditions as resume_token. */
  resume_url?: string | null
  /** UTC deadline past which the wait times out, when the waiting node set timeout_seconds. */
  resume_deadline?: string | null
  /** GET target rendering a self-contained HTML resume form, present under the same conditions as resume_url. */
  resume_form_url?: string | null
  /** UTC instant a cancel was durably recorded; set even when no worker on this replica owns the run. */
  cancel_requested_at?: string | null
  /** The execution that started this one via a core.workflow.call node, or null/absent for a top-level run. */
  parent_execution_id?: string | null
}

export interface RunRead {
  job_id: string
  workflow_id: string
  execution_id: string
  status: 'queued'
}

export interface Schedule {
  id: string
  workflow_id: string
  cron: string
  timezone: string
  enabled: boolean
  payload: Record<string, unknown>
  next_run_at: string | null
  last_run_at: string | null
  /** Set when the schedule's most recent fire failed to enqueue; cleared on a subsequent success. */
  last_error: string | null
  last_failure_at: string | null
  created_at: string
  updated_at: string
}

export interface ScheduleCreate {
  cron: string
  timezone: string
  enabled: boolean
  payload: Record<string, unknown>
}

export type ScheduleUpdate = Partial<ScheduleCreate>

export interface PluginNode {
  node_type: string
  display_name: string
  description: string
  category: string
  version: string
  required_credentials: string[]
  effect: string
}

export interface PluginResourceLimit {
  limit: string
  value: number | null
  enforcement: string
  detail: string
}

export interface Plugin {
  plugin_id: string
  capability_id: string
  display_name: string
  distribution: string
  version: string
  description: string
  runtime: string
  status: string
  healthy: boolean
  bound: boolean
  error: string | null
  discovered_at: string
  initialized_at: string | null
  ready_at: string | null
  stopped_at: string | null
  finished_at: string | null
  active_executions: number
  restart_count: number
  consecutive_failures: number
  last_crash_at: string | null
  restart_at: string | null
  permissions: string[]
  limits: PluginResourceLimit[]
  nodes: PluginNode[]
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
  /** Meaningful only for oauth2_authorization_code: whether the browser OAuth2 dance completed. Null for other types. */
  connected?: boolean | null
}

export interface OAuth2AuthorizeRead {
  authorization_url: string
}

export interface CredentialRequirementRead {
  name: string
  credential_type: string
  purpose: string
  optional: boolean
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
  required_credentials: CredentialRequirementRead[]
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
  /** Additive routing evidence emitted by loop-aware runtimes. */
  edge_id?: string | null
  route_taken?: boolean | null
  reason?: string | null
  iteration?: number | null
  max_iterations?: number | null
  schedule_sequence?: number | null
  /**
   * The run that published the event: one per claim of the job. Ordering ids
   * are dense and increasing within a delivery and nowhere wider, because
   * at-least-once redelivery puts two live workers on one execution.
   */
  delivery_id?: string | null
  /** Optional plugin debug telemetry. The stream remains valid when omitted. */
  plugin_id?: string | null
  plugin_status?: string | null
  progress?: number | null
  log_level?: string | null
  message?: string | null
}

export type StreamFrame =
  | { type: 'snapshot'; state: ExecutionSnapshot }
  | { type: 'event'; event: ExecutionEvent }
  | { type: 'gap'; dropped: number }
  | { type: 'error'; message: string }
