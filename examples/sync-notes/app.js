import {
  AxionSyncClient,
  eqParam,
  makeQuerySpec,
  rowKeyFromString,
  rowKeyId,
} from '../../packages/axion-sync-client/dist/index.js';

const SCHEMA_VERSION = 1;
const TABLE = 'notes';

function randomId() {
  if (globalThis.crypto?.randomUUID) return globalThis.crypto.randomUUID();
  const bytes = new Uint8Array(16);
  if (globalThis.crypto?.getRandomValues) globalThis.crypto.getRandomValues(bytes);
  else for (let i = 0; i < 16; i++) bytes[i] = Math.floor(Math.random() * 256);
  return [...bytes].map((b) => b.toString(16).padStart(2, '0')).join('');
}

function tabId() {
  const key = 'axion-sync-notes-tab-id';
  let id = sessionStorage.getItem(key);
  if (!id) {
    id = randomId();
    sessionStorage.setItem(key, id);
  }
  return id;
}

const client = new AxionSyncClient({
  serverUrl: window.location.origin,
  storageKey: `axion-sync-notes:${tabId()}`,
  schemaVersion: SCHEMA_VERSION,
});

let filterMode = 'active';
let offline = false;
let editingId = null;
let editTitle = '';
let editBody = '';
let newTitle = '';
let newBody = '';
const activity = [];

const $ = (id) => document.getElementById(id);

function specFor(mode) {
  return makeQuerySpec(
    TABLE,
    SCHEMA_VERSION,
    [eqParam('archived', 'archived')],
    { archived: mode === 'archived' },
  );
}

let currentSpec = specFor('active');
let currentKey = client.subscribe(currentSpec);

function escapeHtml(value) {
  return String(value ?? '')
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&#39;');
}

function pushActivity(event) {
  activity.unshift({
    message: `${event.type}: ${event.message}`,
    time: new Date().toLocaleTimeString([], {
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
    }),
  });
  if (activity.length > 12) activity.length = 12;
}

function setFilter(mode) {
  if (filterMode === mode) return;
  if (currentKey) client.unsubscribe(currentKey);
  filterMode = mode;
  editingId = null;
  currentSpec = specFor(mode);
  currentKey = client.subscribe(currentSpec);
  $('filter-active').classList.toggle('active', mode === 'active');
  $('filter-archived').classList.toggle('active', mode === 'archived');
  render();
  if (!offline) void client.sync();
}

function maybeSync() {
  if (!offline) void client.sync();
}

function renderNotes() {
  const rows = client.queryRows(currentSpec);
  const notes = rows.map((row) => ({
    id: rowKeyId(row.key),
    title: typeof row.cells.title === 'string' ? row.cells.title : '(untitled)',
    body: typeof row.cells.body === 'string' ? row.cells.body : '',
    archived: row.cells.archived === true,
    likes: typeof row.cells.likes === 'number' ? row.cells.likes : 0,
    pending: row.pending,
    confirmedSeq: row.confirmedSeq,
  }));
  notes.sort((a, b) => a.id.localeCompare(b.id));

  const list = $('notes-list');
  if (notes.length === 0) {
    list.innerHTML = `<div class="empty-state">No ${escapeHtml(filterMode)} notes ${
      offline ? 'locally' : 'in this query'
    }. Add one above — it appears instantly and syncs in the background.</div>`;
    return;
  }

  list.innerHTML = notes
    .map((note) => {
      const editing = editingId === note.id;
      const tags = [
        note.pending ? '<span class="tag pending">pending local</span>' : '',
        note.archived ? '<span class="tag archived">archived</span>' : '',
        `<span class="tag">seq ${note.confirmedSeq}</span>`,
        note.pending ? `<span class="tag">row ${escapeHtml(note.id.slice(0, 8))}</span>` : '',
      ]
        .filter(Boolean)
        .join('');
      const bodyBlock = editing
        ? `<div class="edit-fields">
             <input id="edit-title" type="text" value="${escapeHtml(editTitle)}" placeholder="Title" />
             <textarea id="edit-body" rows="4" placeholder="Body">${escapeHtml(editBody)}</textarea>
             <div class="note-actions">
               <button class="btn small" data-action="save-edit" data-id="${escapeHtml(note.id)}" type="button">Save</button>
               <button class="btn small ghost" data-action="cancel-edit" type="button">Cancel</button>
             </div>
           </div>`
        : `<p class="note-body">${escapeHtml(note.body) || '<em>No body</em>'}</p>`;
      return `<article class="note-card" data-id="${escapeHtml(note.id)}">
        <div class="note-head">
          <div>
            <h3 class="note-title">${escapeHtml(note.title)}</h3>
            <div class="note-meta">${tags}</div>
          </div>
        </div>
        ${bodyBlock}
        <div class="note-actions">
          <button class="btn small" data-action="like" data-id="${escapeHtml(note.id)}" type="button">♥ ${note.likes}</button>
          ${
            editing
              ? ''
              : `<button class="btn small ghost" data-action="edit" data-id="${escapeHtml(note.id)}" type="button">Edit</button>`
          }
          <button class="btn small ghost" data-action="archive" data-id="${escapeHtml(note.id)}" type="button">
            ${note.archived ? 'Unarchive' : 'Archive'}
          </button>
          <button class="btn small danger" data-action="delete" data-id="${escapeHtml(note.id)}" type="button">Delete</button>
        </div>
      </article>`;
    })
    .join('');
}

function renderStatus() {
  const connection = $('status-connection').querySelector('.status-value');
  connection.textContent = offline ? 'offline (simulated)' : client.isSyncing ? 'syncing…' : 'online';
  connection.className = `status-value ${offline ? 'offline' : 'online'}`;
  $('status-node').textContent = client.nodeIdHex.slice(0, 12);
  $('status-pending').textContent = String(client.pendingCount);
  const cursor = currentKey ? client.queryCursor(currentKey) : undefined;
  $('status-cursor').textContent = cursor === undefined ? 'reset pending' : `seq ${cursor}`;
  $('status-confirmed').textContent = String(client.confirmedRows().length);
  const errorEl = $('status-error');
  const err = client.lastError ?? (client.lastRejection ? `rejected: ${client.lastRejection}` : null);
  errorEl.textContent = err ?? 'none';
  errorEl.className = `status-value error ${err ? 'has-error' : ''}`;
  const offlineButton = $('offline-toggle');
  offlineButton.textContent = offline ? 'Go online' : 'Simulate offline';
  offlineButton.classList.toggle('offline', offline);
}

function renderActivity() {
  const log = $('activity-log');
  if (activity.length === 0) {
    log.innerHTML = '<li><span>No sync activity yet.</span></li>';
    return;
  }
  log.innerHTML = activity
    .map(
      (item) =>
        `<li><span>${escapeHtml(item.message)}</span><span class="activity-time">${escapeHtml(item.time)}</span></li>`,
    )
    .join('');
}

function captureFocus() {
  const active = document.activeElement;
  if (!active || !(active instanceof HTMLElement)) return null;
  const id = active.id;
  if (!id) return null;
  const selectionStart = 'selectionStart' in active ? active.selectionStart : null;
  const selectionEnd = 'selectionEnd' in active ? active.selectionEnd : null;
  return { id, selectionStart, selectionEnd };
}

function restoreFocus(saved) {
  if (!saved) return;
  const el = document.getElementById(saved.id);
  if (!(el instanceof HTMLElement)) return;
  el.focus({ preventScroll: true });
  if (el instanceof HTMLInputElement || el instanceof HTMLTextAreaElement) {
    if (saved.selectionStart !== null && saved.selectionEnd !== null) {
      try {
        el.setSelectionRange(saved.selectionStart, saved.selectionEnd);
      } catch {
        // Some input types do not support selection ranges.
      }
    }
  }
}

function render() {
  const focus = captureFocus();
  renderNotes();
  renderStatus();
  renderActivity();
  restoreFocus(focus);
}

$('add-title').addEventListener('input', (event) => {
  newTitle = event.target.value;
  // Draft state already holds the text; update the focused input without a full render.
});

$('add-body').addEventListener('input', (event) => {
  newBody = event.target.value;
});

$('add-note-form').addEventListener('submit', (event) => {
  event.preventDefault();
  const title = newTitle.trim() || $('add-title').value.trim() || 'Untitled note';
  const body = newBody || $('add-body').value;
  const id = randomId();
  client.commitLocal([
    {
      key: rowKeyFromString(TABLE, id),
      cells: { title, body, archived: false },
    },
  ]);
  newTitle = '';
  newBody = '';
  $('add-title').value = '';
  $('add-body').value = '';
  render();
  maybeSync();
});

$('notes-list').addEventListener('click', (event) => {
  const target = event.target;
  if (!(target instanceof HTMLElement)) return;
  const action = target.dataset.action;
  const id = target.dataset.id;
  if (!action || !id) return;
  const key = rowKeyFromString(TABLE, id);
  switch (action) {
    case 'like':
      client.commitLocal([{ key, counterDeltas: { likes: 1 } }]);
      break;
    case 'edit': {
      const result = client.queryRows(currentSpec).find((row) => rowKeyId(row.key) === id);
      editingId = id;
      editTitle = typeof result?.cells.title === 'string' ? result.cells.title : '';
      editBody = typeof result?.cells.body === 'string' ? result.cells.body : '';
      break;
    }
    case 'cancel-edit':
      editingId = null;
      break;
    case 'save-edit': {
      const titleInput = $('edit-title');
      const bodyInput = $('edit-body');
      if (titleInput instanceof HTMLInputElement) editTitle = titleInput.value;
      if (bodyInput instanceof HTMLTextAreaElement) editBody = bodyInput.value;
      client.commitLocal([
        {
          key,
          cells: {
            title: editTitle.trim() || 'Untitled note',
            body: editBody,
          },
        },
      ]);
      editingId = null;
      break;
    }
    case 'archive': {
      const result = client.queryRows(currentSpec).find((row) => rowKeyId(row.key) === id);
      const nextArchived = !(result?.cells.archived === true);
      client.commitLocal([{ key, cells: { archived: nextArchived } }]);
      if (editingId === id) editingId = null;
      break;
    }
    case 'delete':
      client.commitLocal([{ key, deleted: true }]);
      if (editingId === id) editingId = null;
      break;
  }
  render();
  maybeSync();
});

$('notes-list').addEventListener('input', (event) => {
  const target = event.target;
  if (!(target instanceof HTMLElement)) return;
  if (target.id === 'edit-title' && target instanceof HTMLInputElement) {
    editTitle = target.value;
  } else if (target.id === 'edit-body' && target instanceof HTMLTextAreaElement) {
    editBody = target.value;
  }
});

$('offline-toggle').addEventListener('click', () => {
  offline = !offline;
  pushActivity({
    type: 'state',
    message: offline ? 'simulated offline mode enabled' : 'back online; syncing…',
  });
  render();
  if (!offline) void client.sync();
});

$('sync-now').addEventListener('click', () => {
  pushActivity({ type: 'state', message: 'manual sync requested' });
  render();
  void client.sync();
});

$('filter-active').addEventListener('click', () => setFilter('active'));
$('filter-archived').addEventListener('click', () => setFilter('archived'));

client.onEvent((event) => {
  const meaningful =
    event.type === 'commit-local' ||
    event.type === 'fate' ||
    event.type === 'sync-error' ||
    event.type === 'access-lost' ||
    ((event.type === 'rows' || event.type === 'query-rows' || event.type === 'settled') &&
      ((event.count ?? 0) > 0 || event.reset === true));
  if (meaningful) {
    pushActivity(event);
    render();
  }
});
client.onChange(() => {
  render();
});

window.addEventListener('online', () => {
  if (!offline) {
    pushActivity({ type: 'state', message: 'network online; resuming sync' });
    render();
    void client.sync();
  }
});
window.addEventListener('offline', () => {
  pushActivity({ type: 'state', message: 'network offline; pending changes preserved locally' });
  render();
});
document.addEventListener('visibilitychange', () => {
  if (!document.hidden && !offline) void client.sync();
});

render();
void client.sync();
setInterval(() => {
  if (!offline) void client.sync();
}, 600);
