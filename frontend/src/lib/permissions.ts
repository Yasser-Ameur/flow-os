import type { Permission, Role } from '../api/types'

export const ROLE_PERMISSIONS: Record<Role, readonly Permission[]> = {
  viewer: [
    'workflow.read',
    'execution.read',
    'audit.read',
    'system.read',
  ],
  operator: [
    'workflow.read',
    'execution.read',
    'audit.read',
    'system.read',
    'workflow.write',
    'workflow.execute',
    'credential.read',
    'credential.write',
  ],
  admin: [
    'workflow.read',
    'execution.read',
    'audit.read',
    'system.read',
    'workflow.write',
    'workflow.execute',
    'credential.read',
    'credential.write',
    'workflow.delete',
    'user.manage',
    'role.manage',
  ],
}

export function permissionsFor(roles: readonly Role[]): Permission[] {
  const granted = new Set<Permission>()
  for (const role of roles) {
    for (const permission of ROLE_PERMISSIONS[role] ?? []) {
      granted.add(permission)
    }
  }
  return [...granted]
}

export function can(roles: readonly Role[], permission: Permission): boolean {
  return permissionsFor(roles).includes(permission)
}
