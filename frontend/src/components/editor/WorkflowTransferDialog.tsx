import { useState } from 'react'

import { downloadWorkflowDraft } from '../../lib/workflowDraft'
import { Button, Modal } from '../ui'

export function WorkflowTransferDialog({
  workflowName,
  draftJson,
  onImport,
  onClose,
}: {
  workflowName: string
  draftJson: string
  onImport: (text: string) => string[]
  onClose: () => void
}) {
  const [mode, setMode] = useState<'export' | 'import'>('export')
  const [text, setText] = useState('')
  const [issues, setIssues] = useState<string[]>([])

  function replaceDraft() {
    const nextIssues = onImport(text)
    setIssues(nextIssues)
    if (nextIssues.length === 0) onClose()
  }

  return (
    <Modal title="Transfer workflow JSON" onClose={onClose}>
      <div className="transfer-tabs" role="tablist" aria-label="JSON transfer mode">
        <button type="button" role="tab" aria-selected={mode === 'export'} onClick={() => setMode('export')}>Export</button>
        <button type="button" role="tab" aria-selected={mode === 'import'} onClick={() => setMode('import')}>Import</button>
      </div>
      {mode === 'export' ? (
        <div className="transfer-panel" role="tabpanel">
          <p className="transfer-copy">Download the complete local draft, including unsaved graph changes and editor positions. Credentials and webhook secrets are never included.</p>
          <textarea className="transfer-json" value={draftJson} readOnly aria-label="Exported workflow JSON" spellCheck={false} />
          <div className="confirm-actions"><Button variant="ghost" onClick={onClose}>Close</Button><Button onClick={() => downloadWorkflowDraft(workflowName, draftJson)}>Download JSON</Button></div>
        </div>
      ) : (
        <div className="transfer-panel" role="tabpanel">
          <p className="transfer-warning"><strong>This replaces the current local draft.</strong> It does not save to the server. Export first if the current draft matters.</p>
          <label className="field-group"><span className="field-label">Workflow JSON</span><textarea className="transfer-json" value={text} onChange={(event) => { setText(event.target.value); setIssues([]) }} aria-label="Workflow JSON to import" placeholder="Paste a FlowOS workflow draft…" spellCheck={false} /></label>
          {issues.length > 0 && <div className="transfer-issues" role="alert"><strong>Import not applied</strong><ul>{issues.map((issue, index) => <li key={`${issue}-${index}`}>{issue}</li>)}</ul></div>}
          <div className="confirm-actions"><Button variant="ghost" onClick={onClose}>Cancel</Button><Button variant="danger" disabled={text.trim() === ''} onClick={replaceDraft}>Replace local draft</Button></div>
        </div>
      )}
    </Modal>
  )
}
