/** Seed data and template for the workflow a new project starts with.
 *
 * The template node renders against the seed's own keys plus a `workflow.*`
 * scope drawn from the run payload (see
 * backend/src/flowforge/infrastructure/nodes/template.py). A default
 * workflow must run green with an empty payload and on a cron fire, so its
 * template may only reference the seed's own keys — never `workflow.*` or
 * anything else that depends on a payload being supplied.
 */
export const DEFAULT_WORKFLOW_SEED = { greeting: 'Hello from FlowOS' }

export const DEFAULT_WORKFLOW_TEMPLATE = '$greeting'

const VARIABLE = /\$\$|\$([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z0-9_]+)*)/g

/** Top-level variable names (before any `.path`) referenced by a `$name` template string. */
export function extractTemplateVariables(template: string): string[] {
  const names: string[] = []
  for (const match of template.matchAll(VARIABLE)) {
    const path = match[1]
    if (path) names.push(path.split('.')[0])
  }
  return names
}
