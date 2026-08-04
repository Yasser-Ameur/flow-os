import { Navigate, Route, Routes } from 'react-router-dom'

import { RequireAuth } from './components/RequireAuth'
import { AppLayout } from './layouts/AppLayout'
import { BootstrapPage } from './pages/BootstrapPage'
import { CredentialsPage } from './pages/CredentialsPage'
import { ExecutionsPage } from './pages/ExecutionsPage'
import { ExecutionViewerPage } from './pages/ExecutionViewerPage'
import { LoginPage } from './pages/LoginPage'
import { SettingsPage } from './pages/SettingsPage'
import { WorkflowEditorPage } from './pages/WorkflowEditorPage'
import { WorkflowsPage } from './pages/WorkflowsPage'

function App() {
  return (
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
  )
}

export default App
