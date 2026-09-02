/** Form shape and payload assembly for each stored credential type.
 *
 * Mirrors backend/src/flowforge/presentation/api/schemas.py's
 * CredentialCreate validation and docs/api.md's credentials section: every
 * field is required unless marked otherwise, and `secret` fields are entered
 * masked (never a reason to differ from the plaintext-on-create contract).
 */
export interface CredentialField {
  key: string
  label: string
  secret?: boolean
  required?: boolean
}

export interface CredentialTypeOption {
  value: string
  label: string
  hint?: string
  fields: CredentialField[]
}

export const CREDENTIAL_TYPES: CredentialTypeOption[] = [
  { value: 'api_key', label: 'API key', fields: [{ key: 'api_key', label: 'API key', secret: true }] },
  { value: 'bearer', label: 'Bearer token', fields: [{ key: 'token', label: 'Token', secret: true }] },
  {
    value: 'basic',
    label: 'Basic auth',
    fields: [
      { key: 'username', label: 'Username' },
      { key: 'password', label: 'Password', secret: true },
    ],
  },
  {
    value: 'oauth2_client_credentials',
    label: 'OAuth2 client credentials',
    hint: 'Implements the client-credentials grant — a service-to-service flow with no browser step.',
    fields: [
      { key: 'token_url', label: 'Token URL' },
      { key: 'client_id', label: 'Client ID' },
      { key: 'client_secret', label: 'Client secret', secret: true },
      { key: 'scope', label: 'Scope (space separated)', required: false },
      { key: 'audience', label: 'Audience', required: false },
    ],
  },
  {
    value: 'oauth2_authorization_code',
    label: 'OAuth2 authorization code',
    hint: 'Connect after saving',
    fields: [
      { key: 'authorization_url', label: 'Authorization URL' },
      { key: 'token_url', label: 'Token URL' },
      { key: 'client_id', label: 'Client ID' },
      { key: 'client_secret', label: 'Client secret', secret: true },
      { key: 'scope', label: 'Scope (space separated)', required: false },
      { key: 'audience', label: 'Audience', required: false },
    ],
  },
]

export type PayloadResult = { ok: true; payload: Record<string, string> } | { ok: false; error: string }

/** Trims each field's value and validates the required ones are non-empty; optional empties are dropped. */
export function buildCredentialPayload(fields: CredentialField[], values: Record<string, string>): PayloadResult {
  const payload: Record<string, string> = {}
  for (const field of fields) {
    const value = values[field.key]?.trim() ?? ''
    if (value === '') {
      if (field.required === false) continue
      return { ok: false, error: `${field.label} is required` }
    }
    payload[field.key] = value
  }
  return { ok: true, payload }
}
