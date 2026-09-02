import { describe, expect, it } from 'vitest'

import { parseOAuth2Query } from './oauth2Query'

describe('oauth2 callback query parsing', () => {
  it('Reads a connected credential id', () => {
    expect(parseOAuth2Query('?connected=cred-123')).toEqual({
      kind: 'connected',
      credentialId: 'cred-123',
      message: 'Credential connected.',
    })
  })

  it('Reads an error message', () => {
    expect(parseOAuth2Query('?error=access_denied')).toEqual({
      kind: 'error',
      credentialId: null,
      message: 'access_denied',
    })
  })

  it('Prefers connected when both are somehow present', () => {
    expect(parseOAuth2Query('?connected=cred-1&error=oops')?.kind).toBe('connected')
  })

  it('Returns null when neither parameter is present', () => {
    expect(parseOAuth2Query('')).toBeNull()
    expect(parseOAuth2Query('?foo=bar')).toBeNull()
  })
})
