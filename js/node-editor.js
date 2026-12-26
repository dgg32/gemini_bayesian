// ── Backend calls ─────────────────────────────────────────────────────────────

// Send a change to the backend. Returns the response body, or null after
// telling the user why the change was rejected.
async function sendChange(method, path, body) {
    const sep = path.includes('?') ? '&' : '?';
    const options = { method };
    if (body) {
        options.headers = { 'Content-Type': 'application/json' };
        options.body = JSON.stringify(body);
    }
    try {
        const res = await fetch(`http://localhost:8000${path}${sep}project=${encodeURIComponent(currentProject)}`, options);
        const data = await res.json().catch(() => ({}));
        if (res.ok) return data;
        const detail = typeof data.detail === 'string' ? data.detail : JSON.stringify(data.detail ?? res.statusText);
        alert(`Not saved: ${detail}`);
    } catch (e) {
        alert(`Not saved: could not reach the backend (${e.message}).`);
    }
    return null;
}

// Apply parents/CPTs that the backend changed as a consequence of an edit
function applyUpdatedNodes(updatedNodes) {
    for (const [id, changes] of Object.entries(updatedNodes || {})) {
        globalNodeData[id] = { ...globalNodeData[id], ...changes };
        nodesSet.update({ id, title: formatTooltip(globalNodeData[id]) });
    }
}

// ── Unsaved-changes indicators ────────────────────────────────────────────────

function markNodeDirty()  { document.getElementById('node-dirty-badge').style.display = 'inline-block'; }
function clearNodeDirty() { document.getElementById('node-dirty-badge').style.display = 'none'; }
function markEdgeDirty()  { document.getElementById('edge-dirty-badge').style.display = 'inline-block'; }
function clearEdgeDirty() { document.getElementById('edge-dirty-badge').style.display = 'none'; }

function populateLabelFields(lbl) {
    lbl = lbl || '';
    document.getElementById('n-label').value = lbl;
    document.getElementById('n-label-color').value = (lbl && labelColors[lbl]) ? labelColors[lbl] : '#ffffcc';
}

function onLabelInput() {
    const lbl = document.getElementById('n-label').value.trim();
    if (lbl && labelColors[lbl]) {
        document.getElementById('n-label-color').value = labelColors[lbl];
    } else if (!lbl) {
        document.getElementById('n-label-color').value = '#ffffcc';
    }
}

// ── Property editor ──────────────────────────────────────────────────────────

function buildPropsTable(entries, removeFn) {
    if (!entries.length)
        return '<i style="font-size:11px; color:#999;">(none)</i>';
    return `<table class="props-table">
        <thead><tr><th>Key</th><th>Value</th><th>Type</th><th></th></tr></thead>
        <tbody>` +
        entries.map(([key, {value, type}]) =>
            `<tr>
                <td class="props-td-key" title="${escHtml(key)}">${escHtml(key)}</td>
                <td class="props-td-val" title="${escHtml(value)}">${escHtml(value)}</td>
                <td class="props-td-type">${escHtml(type)}</td>
                <td><button class="prop-remove" data-key="${escHtml(key)}" onclick="${removeFn}(this.dataset.key)">×</button></td>
            </tr>`
        ).join('') +
        `</tbody></table>`;
}

function renderPropertiesList() {
    document.getElementById('properties-list').innerHTML =
        buildPropsTable(Object.entries(currentProperties), 'removeProperty');
}

function addProperty() {
    const key   = document.getElementById('prop-key').value.trim();
    const value = document.getElementById('prop-value').value.trim();
    const type  = document.getElementById('prop-type').value;
    if (!key) { alert('Property key is required.'); return; }
    currentProperties[key] = { value, type };
    if (currentNodeId && globalNodeData[currentNodeId])
        globalNodeData[currentNodeId].properties = { ...currentProperties };
    renderPropertiesList();
    document.getElementById('prop-key').value   = '';
    document.getElementById('prop-value').value = '';
    markNodeDirty();
}

function removeProperty(key) {
    delete currentProperties[key];
    if (currentNodeId && globalNodeData[currentNodeId])
        globalNodeData[currentNodeId].properties = { ...currentProperties };
    renderPropertiesList();
    markNodeDirty();
}

// ── Edge property editor ──────────────────────────────────────────────────────

function renderEdgePropertiesList() {
    document.getElementById('edge-properties-list').innerHTML =
        buildPropsTable(Object.entries(currentEdgeProperties), 'removeEdgeProperty');
}

function addEdgeProperty() {
    const key   = document.getElementById('edge-prop-key').value.trim();
    const value = document.getElementById('edge-prop-value').value.trim();
    const type  = document.getElementById('edge-prop-type').value;
    if (!key) { alert('Property key is required.'); return; }
    currentEdgeProperties[key] = { value, type };
    renderEdgePropertiesList();
    document.getElementById('edge-prop-key').value   = '';
    document.getElementById('edge-prop-value').value = '';
    markEdgeDirty();
}

function removeEdgeProperty(key) {
    delete currentEdgeProperties[key];
    renderEdgePropertiesList();
    markEdgeDirty();
}

async function saveEdgeLabel() {
    if (!currentEdge) return;
    const label      = document.getElementById('edge-label-input').value.trim();
    const properties = { ...currentEdgeProperties };
    if (!await sendChange('POST', '/edge', { from_id: currentEdge.from, to_id: currentEdge.to, label, properties })) return;
    currentEdge.edgeLabel   = label;
    currentEdge.properties  = properties;
    // Update the vis-network edge label and tooltip
    const edgeArr = edgesSet.get({ filter: e => e.from === currentEdge.from && e.to === currentEdge.to });
    if (edgeArr.length > 0) {
        edgesSet.update({
            id: edgeArr[0].id,
            label,
            edgeLabel: label,
            properties,
            title: `${currentEdge.from} ➔ ${currentEdge.to}` + (label ? ` [${label}]` : ''),
        });
    }
    clearEdgeDirty();
}

async function deleteEdge() {
    if (!currentEdge) return;
    const { from: fromId, to: toId } = currentEdge;
    if (!confirm(`Delete edge "${fromId} → ${toId}"?`)) return;

    const result = await sendChange('DELETE', `/edge?from_id=${encodeURIComponent(fromId)}&to_id=${encodeURIComponent(toId)}`);
    if (!result) return;

    // Remove from vis-network
    const edgeArr = edgesSet.get({ filter: e => e.from === fromId && e.to === toId });
    edgeArr.forEach(e => edgesSet.remove(e.id));

    // The child lost a parent, so the backend reset its CPT
    applyUpdatedNodes(result.updated_nodes);

    // Reset edge panel
    currentEdge = null;
    document.getElementById('edge-section').style.display = 'none';
}

async function addNewNode() {
    currentEdge = null;
    document.getElementById('edge-section').style.display = 'none';
    document.getElementById('node-section').style.display = 'block';
    const raw = prompt('Node ID:');
    if (!raw) return;
    const id = raw.trim();
    if (!id) return;
    if (globalNodeData[id]) {
        alert(`Node "${id}" already exists. Click it on the canvas to edit it.`);
        return;
    }

    const states = ['Yes', 'No'];
    const cpt = [[0.5], [0.5]];

    if (!await sendChange('POST', '/node', { id, states, parents: [], cpt, label: '', properties: {} })) return;

    globalNodeData[id] = { id, states, parents: [], cpt, nodeLabel: '', properties: {} };
    nodesSet.add({
        id, states, parents: [], cpt,
        label: `${id}\n` + states.map(s => `${s}: ?`).join('\n'),
        title: formatTooltip(globalNodeData[id]),
        shape: 'box', color: '#ffffcc', font: { align: 'left', face: 'monospace' }
    });

    // Load the new node into the editor panel
    document.getElementById('edit-title').textContent = 'Add / Edit Node';
    const nIdField = document.getElementById('n-id');
    nIdField.value = id;
    nIdField.readOnly = false;
    document.getElementById('n-states').value = states.join(', ');
    document.getElementById('n-parents').value = '';
    populateLabelFields('');
    currentNodeId = id;
    currentProperties = {};
    renderPropertiesList();
    document.getElementById('cpt-label').textContent = 'CPT Matrix';
    generateCPTTable(cpt);
}

async function saveNode() {
    const nodeId = document.getElementById('n-id').value.trim();
    const states = document.getElementById('n-states').value.split(',').map(s => s.trim()).filter(s => s);
    const parents = document.getElementById('n-parents').value
        ? document.getElementById('n-parents').value.split(',').map(s => s.trim()).filter(s => s)
        : [];

    if (wouldCreateCycle(nodeId, parents)) {
        alert(`Cannot save: adding ${parents.length === 1 ? `"${parents[0]}"` : 'these parents'} as parent(s) of "${nodeId}" would create a cycle in the Bayesian Network.`);
        return;
    }

    const cols = document.querySelectorAll('.cpt-input[data-r="0"]').length;

    let cpt;
    if (cols > 0) {
        cpt = [];
        for (let r = 0; r < states.length; r++) {
            let rowArr = [];
            for (let c = 0; c < cols; c++) {
                const input = document.querySelector(`.cpt-input[data-r="${r}"][data-c="${c}"]`);
                rowArr.push(parseFloat(input.value) || 0);
            }
            cpt.push(rowArr);
        }
    } else {
        // No CPT inputs visible; preserve existing CPT from memory
        cpt = globalNodeData[nodeId]?.cpt ?? [];
    }

    // Warn about CPT columns that don't sum to 1 (normalized by the backend)
    // and empty ones (allowed as a draft, but they block inference)
    if (cols > 0) {
        const badCols = [], emptyCols = [];
        for (let c = 0; c < cols; c++) {
            const sum = cpt.reduce((acc, row) => acc + (row[c] ?? 0), 0);
            if (sum === 0) emptyCols.push(c + 1);
            else if (Math.abs(sum - 1.0) > 0.001) badCols.push(c + 1);
        }
        const warnings = [];
        if (badCols.length > 0)
            warnings.push(`CPT column(s) ${badCols.join(', ')} do not sum to 1 and will be normalized for inference.`);
        if (emptyCols.length > 0)
            warnings.push(`CPT column(s) ${emptyCols.join(', ')} are empty. Inference will not run until they are filled in.`);
        if (warnings.length > 0 && !confirm(`${warnings.join('\n')}\n\nSave anyway?`)) return;
    }

    const nodeLabel  = document.getElementById('n-label').value.trim();
    const labelColor = document.getElementById('n-label-color').value;
    const properties = { ...currentProperties };

    const result = await sendChange('POST', '/node', { id: nodeId, states, parents, cpt, label: nodeLabel, properties });
    if (!result) return;

    if (nodeLabel && await sendChange('POST', '/label', { name: nodeLabel, color: labelColor }))
        labelColors[nodeLabel] = labelColor;

    const nodeColor = (nodeLabel && labelColors[nodeLabel]) ? labelColors[nodeLabel] : '#ffffcc';

    // Update in-place: avoid full canvas redraw
    const oldParents = globalNodeData[nodeId]?.parents || [];
    globalNodeData[nodeId] = { ...globalNodeData[nodeId], id: nodeId, states, parents, cpt, nodeLabel, properties };

    // Update just this node's tooltip and color (canvas position preserved)
    if (nodesSet.get(nodeId)) {
        nodesSet.update({ id: nodeId, color: nodeColor, title: formatTooltip(globalNodeData[nodeId]) });
    } else {
        // New node: add it
        nodesSet.add({
            id: nodeId, states, parents, cpt,
            label: `${nodeId}\n` + states.map(s => `${s}: ?`).join('\n'),
            title: formatTooltip(globalNodeData[nodeId]),
            shape: 'box', color: nodeColor, font: { align: 'left', face: 'monospace' }
        });
    }

    // Changing states realigns the children's CPTs on the backend
    applyUpdatedNodes(result.updated_nodes);

    // Propagate new label color to all other canvas nodes in the same label
    if (nodeLabel) {
        const siblings = Object.values(globalNodeData).filter(n => n.nodeLabel === nodeLabel && n.id !== nodeId);
        if (siblings.length > 0)
            nodesSet.update(siblings.map(n => ({ id: n.id, color: nodeColor })));
    }

    // Sync edges: remove deleted parents, add new ones
    const removedParents = oldParents.filter(p => !parents.includes(p));
    const addedParents = parents.filter(p => !oldParents.includes(p));

    removedParents.forEach(p => {
        const edge = edgesSet.get({ filter: e => e.from === p && e.to === nodeId })[0];
        if (edge) edgesSet.remove(edge.id);
    });
    addedParents.forEach(p => {
        edgesSet.add({ from: p, to: nodeId, arrows: 'to', title: `${p} ➔ ${nodeId}`, label: '', edgeLabel: '' });
    });

    document.getElementById('cpt-table-container').innerHTML = '<i>Node saved.</i>';
    document.getElementById('edit-title').textContent = 'Add / Edit Node';
    document.getElementById('cpt-label').textContent = 'CPT Matrix';
    renderPropertiesList();
    clearNodeDirty();
}

async function deleteNode() {
    const nodeId = document.getElementById('n-id').value.trim();
    if (!nodeId || !globalNodeData[nodeId]) {
        alert('Select an existing node first.');
        return;
    }

    if (!confirm(`Delete node "${nodeId}" and all its connected edges?`)) return;

    const result = await sendChange('DELETE', `/node/${encodeURIComponent(nodeId)}`);
    if (!result) return;

    // Remove all edges connected to this node
    edgesSet.get({ filter: e => e.from === nodeId || e.to === nodeId })
            .forEach(e => edgesSet.remove(e.id));

    // Remove the node from the canvas
    nodesSet.remove(nodeId);

    delete globalNodeData[nodeId];
    // The children lost a parent, so the backend reset their CPTs
    applyUpdatedNodes(result.updated_nodes);

    // Reset panel
    resetEditorPanel();
    document.getElementById('cpt-table-container').innerHTML = '<i>Node deleted.</i>';
}

function resetEditorPanel() {
    currentNodeId = null;
    currentEdge = null;
    currentProperties = {};
    currentEdgeProperties = {};

    const nIdField = document.getElementById('n-id');
    nIdField.value = '';
    nIdField.readOnly = false;
    document.getElementById('n-states').value = '';
    document.getElementById('n-parents').value = '';
    populateLabelFields('');
    document.getElementById('cpt-table-container').innerHTML = '';
    document.getElementById('edit-title').textContent = 'Add / Edit Node';
    document.getElementById('cpt-label').textContent = 'CPT Matrix';
    renderPropertiesList();

    document.getElementById('edge-label-input').value = '';
    document.getElementById('edge-section').style.display = 'none';
    renderEdgePropertiesList();

    clearNodeDirty();
    clearEdgeDirty();
}
