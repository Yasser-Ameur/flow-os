/**
 * Reads the `connected`/`error` query parameters the API's
 * `/oauth2/callback` redirect leaves on `/credentials?connected=<id>` or
 * `/credentials?error=<message>` after the browser OAuth2 authorization-code
 * dance completes.
 */
export interface OAuth2QueryNotice {
  kind: 'connected' | 'error'
  credentialId: string | null
  message: string
}

/** Parses a location `search` string; returns null when neither parameter is present. */
export function parseOAuth2Query(search: string): OAuth2QueryNotice | null {
  const params = new URLSearchParams(search)
  const connected = params.get('connected')
  if (connected !== null) {
    return { kind: 'connected', credentialId: connected, message: 'Credential connected.' }
  }
  const error = params.get('error')
  if (error !== null) {
    return { kind: 'error', credentialId: null, message: error }
  }
  return null
}
