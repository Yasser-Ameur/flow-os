/** Display and copy helpers for a paused execution's resume access (resume_token/resume_url/resume_deadline). */

/** Masks a resume token, keeping only its last four characters visible. */
export function maskResumeToken(token: string): string {
  if (token.length <= 4) return '•'.repeat(token.length)
  return `•••• ${token.slice(-4)}`
}

/** Formats a UTC resume deadline in the viewer's local time, or a placeholder when the wait has none. */
export function resumeDeadlineLocal(deadline: string | null | undefined): string {
  return deadline === null || deadline === undefined ? 'No deadline' : new Date(deadline).toLocaleString()
}

/** A ready-to-paste curl line that resumes the run via X-FlowOS-Resume-Token, no platform login needed. */
export function buildResumeCurl(resumeUrl: string, resumeToken: string): string {
  return `curl -X POST ${resumeUrl} -H "X-FlowOS-Resume-Token: ${resumeToken}" -H "Content-Type: application/json" -d '{"payload": {}}'`
}
