import { describe, expect, it } from 'vitest'

import { CREDENTIAL_TYPES, buildCredentialPayload } from './credentialFields'

const oauth2Fields = CREDENTIAL_TYPES.find((type) => type.value === 'oauth2_client_credentials')!.fields

describe('buildCredentialPayload', () => {
  it('builds the payload when every required field is filled', () => {
    const result = buildCredentialPayload(oauth2Fields, {
      token_url: 'https://auth.example.com/token',
      client_id: 'id123',
      client_secret: 'sh#-secret',
    })
    expect(result).toEqual({
      ok: true,
      payload: {
        token_url: 'https://auth.example.com/token',
        client_id: 'id123',
        client_secret: 'sh#-secret',
      },
    })
  })

  it('includes optional fields when provided', () => {
    const result = buildCredentialPayload(oauth2Fields, {
      token_url: 'https://auth.example.com/token',
      client_id: 'id123',
      client_secret: 'sh#-secret',
      scope: 'read write',
      audience: 'https://api.example.com',
    })
    expect(result.ok).toBe(true)
    if (result.ok) {
      expect(result.payload.scope).toBe('read write')
      expect(result.payload.audience).toBe('https://api.example.com')
    }
  })

  it('omits empty optional fields rather than sending blank strings', () => {
    const result = buildCredentialPayload(oauth2Fields, {
      token_url: 'https://auth.example.com/token',
      client_id: 'id123',
      client_secret: 'sh#-secret',
      scope: '  ',
    })
    expect(result.ok).toBe(true)
    if (result.ok) {
      expect('scope' in result.payload).toBe(false)
    }
  })

  it('fails when a required field is missing', () => {
    const result = buildCredentialPayload(oauth2Fields, {
      token_url: 'https://auth.example.com/token',
      client_id: 'id123',
    })
    expect(result).toEqual({ ok: false, error: 'Client secret is required' })
  })

  it('trims whitespace before validating', () => {
    const result = buildCredentialPayload(oauth2Fields, {
      token_url: '  https://auth.example.com/token  ',
      client_id: 'id123',
      client_secret: 'sh#-secret',
    })
    expect(result.ok).toBe(true)
    if (result.ok) {
      expect(result.payload.token_url).toBe('https://auth.example.com/token')
    }
  })
})

describe('oauth2_authorization_code credential type', () => {
  const authCode = CREDENTIAL_TYPES.find((type) => type.value === 'oauth2_authorization_code')!

  it('carries the "Connect after saving" hint', () => {
    expect(authCode.hint).toBe('Connect after saving')
  })

  it('builds the payload from its authorization_url, token_url, and client fields', () => {
    const result = buildCredentialPayload(authCode.fields, {
      authorization_url: 'https://auth.example.com/authorize',
      token_url: 'https://auth.example.com/token',
      client_id: 'id123',
      client_secret: 'sh#-secret',
    })
    expect(result).toEqual({
      ok: true,
      payload: {
        authorization_url: 'https://auth.example.com/authorize',
        token_url: 'https://auth.example.com/token',
        client_id: 'id123',
        client_secret: 'sh#-secret',
      },
    })
  })
})
