import { lazy, Suspense } from 'react'
import { Navigate, Route, Routes } from 'react-router-dom'

import { RequireAuth } from './components/RequireAuth'
import { Spinner } from './components/ui'
import { AppLayout } from './layouts/AppLayout'

const BootstrapPage = lazy(() => import('./pages/BootstrapPage').then((module) => ({ default: module.BootstrapPage })))
const CredentialsPage = lazy(() => import('./pages/CredentialsPage').then((module) => ({ default: module.CredentialsPage })))
const ExecutionsPage = lazy(() => import('./pages/ExecutionsPage').then((module) => ({ default: module.ExecutionsPage })))
const ExecutionViewerPage = lazy(() => import('./pages/ExecutionViewerPage').then((module) => ({ default: module.ExecutionViewerPage })))
const LoginPage = lazy(() => import('./pages/LoginPage').then((module) => ({ default: module.LoginPage })))
const SettingsPage = lazy(() => import('./pages/SettingsPage').then((module) => ({ default: module.SettingsPage })))
const WorkflowEditorPage = lazy(() => import('./pages/WorkflowEditorPage').then((module) => ({ default: module.WorkflowEditorPage })))
const WorkflowsPage = lazy(() => import('./pages/WorkflowsPage').then((module) => ({ default: module.WorkflowsPage })))

function App() {
  return (
    <Suspense fallback={<div className="route-loading"><Spinner label="Loading page" /></div>}>
      <Routes>
      <Route path="/login" element={<LoginPage />} />
      <Route path="/bootstrap" element={<BootstrapPage />} />
      <Route
        element={
          <RequireAuth>
            <AppLayout />
          </RequireAuth>
        }
      >
        <Route index element={<Navigate to="/workflows" replace />} />
        <Route path="workflows" element={<WorkflowsPage />} />
        <Route path="workflows/:workflowId" element={<WorkflowEditorPage />} />
        <Route path="executions" element={<ExecutionsPage />} />
        <Route path="executions/:executionId" element={<ExecutionViewerPage />} />
        <Route path="credentials" element={<CredentialsPage />} />
        <Route path="settings" element={<SettingsPage />} />
      </Route>
      <Route path="*" element={<Navigate to="/workflows" replace />} />
      </Routes>
    </Suspense>
  )
}

export default App
