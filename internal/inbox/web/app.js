"use strict";

// Everything shown here comes from strangers' requests, so it is only ever
// added as text, never as HTML.

const $ = (id) => document.getElementById(id);
const POLL_MS = 2000;

let events = [];      // summaries, newest first
let hasMore = false;
let sourceCount = 0;
let selected = null;  // event id
let shown = "";       // JSON of the rendered detail, to skip needless redraws
let listShown = "";   // same, for the list
let rawView = false;

function el(tag, props = {}, ...children) {
  const node = document.createElement(tag);
  for (const [k, v] of Object.entries(props)) {
    if (k in node) node[k] = v;
    else node.setAttribute(k, v);
  }
  node.append(...children.filter((c) => c != null));
  return node;
}

async function api(path, options) {
  const res = await fetch(path, options);
  const data = await res.json();
  if (!res.ok) throw Object.assign(new Error(data.error), { status: res.status });
  return data;
}

const time = (ms) => new Date(ms).toLocaleTimeString([], { hour12: false });
const dateTime = (ms) => new Date(ms).toLocaleString([], { hour12: false });

function size(n) {
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / 1024 / 1024).toFixed(1)} MB`;
}

function badge(state, trigger, code) {
  let text = { pending: "Queued", in_progress: "Sending", succeeded: "Delivered", failed: "Failed" }[state];
  if (state === "pending" && trigger === "retry") text = "Retry waiting";
  if (code) text += ` ${code}`;
  return el("span", { className: `badge ${state}` }, text);
}

// Indents JSON without re-encoding it: JSON.stringify would silently change
// large numbers and values like 1.0. Returns null if text isn't JSON.
function formatJSON(text) {
  try {
    JSON.parse(text);
    const tokens = text.match(/"[^"\\]*(?:\\.[^"\\]*)*"|[{}[\],:]|[^\s{}[\],:"]+/g);
    const indent = () => "\n" + "  ".repeat(Math.min(depth, 50));
    let depth = 0;
    let out = "";
    tokens.forEach((t, i) => {
      if (t === "{" || t === "[") {
        depth++;
        out += t;
        if (!"}]".includes(tokens[i + 1])) out += indent();
      } else if (t === "}" || t === "]") {
        depth--;
        if (!"{[".includes(tokens[i - 1])) out += indent();
        out += t;
      } else if (t === ",") out += t + indent();
      else if (t === ":") out += ": ";
      else out += t;
    });
    return out;
  } catch {
    return null;
  }
}

// --- List ---

function renderList() {
  // Redrawing between mousedown and mouseup would swallow the click.
  const key = JSON.stringify([events, hasMore, selected]);
  if (key === listShown) return;
  listShown = key;
  const focused = document.activeElement?.dataset?.id;
  $("list").replaceChildren(...events.map((e) => {
    const button = el("button", { onclick: () => { location.hash = e.id; } },
      el("span", { className: "name" }, e.source_id),
      badge(e.status, e.trigger, e.response_status),
      el("span", { className: "muted" }, `#${e.id} · ${size(e.body_size)}`),
      el("span", { className: "muted", title: dateTime(e.received_at) }, time(e.received_at)));
    button.dataset.id = e.id;
    button.setAttribute("aria-current", e.id === selected);
    return el("li", {}, button);
  }));
  if (focused) $("list").querySelector(`[data-id="${focused}"]`)?.focus({ preventScroll: true });
  $("more").hidden = !hasMore;
}

function eventsURL(before) {
  const q = new URLSearchParams();
  if ($("filter").value) q.set("source_id", $("filter").value);
  if (before) q.set("before", before);
  return `events?${q}`;
}

async function refreshList() {
  const filter = $("filter").value;
  const page = await api(eventsURL());
  if (filter !== $("filter").value) return; // changed while loading
  const oldest = page.events.at(-1)?.id ?? 0;
  const older = events.filter((e) => e.id < oldest);
  // Keep pages already loaded, unless so much arrived that there's a gap.
  if (older.length && events[0].id >= oldest) {
    events = [...page.events, ...older];
  } else {
    events = page.events;
    hasMore = page.has_more;
  }
  renderList();
}

async function refreshSources() {
  const { sources } = await api("sources");
  sourceCount = sources.length;
  const filter = $("filter");
  const current = filter.value;
  if (filter.options.length !== sources.length + 1) {
    filter.replaceChildren(el("option", { value: "" }, "All sources"),
      ...sources.map((s) => el("option", { value: s.id }, s.id)));
    filter.value = current;
  }
}

// --- Detail ---

function renderEmpty() {
  const key = `empty ${sourceCount > 0} ${events.length > 0}`;
  if (shown === key) return;
  shown = key;
  let content;
  if (events.length) {
    content = [el("p", { className: "muted" }, "Select an event to see its payload and deliveries.")];
  } else if (sourceCount) {
    content = [el("h2", {}, "No events yet"),
      el("p", {}, "Point your webhook sender at /in/<source> on the ingest port, or send a test event:"),
      el("pre", {}, `curl localhost:8080/in/${$("filter").value || $("filter").options[1].value} -d '{"hello":"world"}'`)];
  } else {
    content = [el("h2", {}, "Add your first source"),
      el("p", {}, "A source forwards the webhooks it receives to one target URL."),
      el("pre", {}, `curl -X PUT ${location.origin}/sources/github \\\n  -d '{"target_url":"http://localhost:3000/webhooks"}'`),
      el("p", { className: "muted" }, "Running in Docker? Use host.docker.internal instead of localhost in the target URL.")];
  }
  $("detail").replaceChildren(el("div", { className: "empty" }, ...content));
}

function attemptRow(a) {
  const started = a.started_at ?? a.available_at;
  let result;
  if (a.error) result = el("span", { className: "error" }, a.error);
  else if (a.response_body) result = el("details", {}, el("summary", {}, "Response body"), el("pre", {}, a.response_body));
  else if (a.state === "pending" && a.trigger === "retry") result = `Due at ${time(a.available_at)}`;
  return el("tr", {},
    el("td", { className: "nowrap" }, badge(a.state, a.trigger, a.response_status)),
    el("td", { className: "nowrap" }, { ingest: "First delivery", retry: "Automatic retry", replay: "Manual replay" }[a.trigger]),
    el("td", { className: "nowrap muted", title: dateTime(started) }, a.started_at ? time(started) : "–"),
    el("td", { className: "nowrap muted" }, a.finished_at ? `${a.finished_at - a.started_at} ms` : "–"),
    el("td", {}, result));
}

function payload(e) {
  const formatted = e.body && !e.body_truncated ? formatJSON(e.body) : null;
  const pre = el("pre", { tabIndex: 0 });
  const toggle = el("button", {});
  const draw = () => {
    pre.textContent = formatted && !rawView ? formatted : e.body;
    toggle.textContent = rawView ? "Show formatted" : "Show raw";
  };
  toggle.onclick = () => { rawView = !rawView; draw(); };
  draw();
  let content = pre;
  if (e.body_size === 0) content = el("p", { className: "muted" }, "The request had no body.");
  else if (e.body === null) content = el("p", { className: "muted" }, "This body isn’t text. Download it to inspect it.");
  return el("section", {},
    el("div", { className: "bar" }, el("h3", {}, "Payload"),
      el("span", { className: "muted" }, size(e.body_size) + (e.body_truncated ? ", only the start is shown" : "")),
      formatted ? toggle : null,
      e.body_size ? el("a", { href: `events/${e.id}/body` }, "Download exact bytes") : null),
    content);
}

function renderDetail(e) {
  const key = JSON.stringify(e);
  if (key === shown) return;
  // A new delivery state shouldn't scroll the payload the user is reading.
  const scroll = $("detail").dataset.id === String(e.id) ? $("detail").querySelector("section:nth-of-type(2) pre")?.scrollTop : 0;
  const hadFocus = $("detail").querySelector(".replay") === document.activeElement;
  shown = key;
  $("detail").dataset.id = e.id;

  const failed = el("p", { className: "error", role: "alert", hidden: true });
  const replay = el("button", { className: "replay" }, "Replay");
  replay.onclick = async () => {
    replay.disabled = true;
    failed.hidden = true;
    try {
      await api(`events/${e.id}/replay`, { method: "POST" });
      await refresh();
    } catch (err) {
      failed.textContent = `Replay was not queued: ${err.message}`;
      failed.hidden = false;
    }
    replay.disabled = false;
  };

  $("detail").replaceChildren(
    el("div", { className: "top" }, el("h2", {}, `${e.source_id} #${e.id}`),
      badge(e.status, e.trigger, e.response_status), replay),
    el("p", { className: "meta muted" },
      `Received ${dateTime(e.received_at)} from ${e.remote_addr}` + (e.raw_query ? ` with query ?${e.raw_query}` : "")),
    failed,
    el("section", {},
      el("div", { className: "bar" }, el("h3", {}, "Deliveries")),
      el("div", { className: "scroll" }, el("table", {},
        el("thead", {}, el("tr", {}, ...["Status", "Type", "Sent", "Took", "Result"].map((h) => el("th", { scope: "col" }, h)))),
        el("tbody", {}, ...e.attempts.map(attemptRow))))),
    payload(e),
    el("section", {},
      el("div", { className: "bar" }, el("h3", {}, "Headers")),
      el("table", { className: "headers" }, el("tbody", {},
        ...[["Host", [e.host]], ...Object.entries(e.headers)].flatMap(([name, values]) =>
          values.map((v) => el("tr", {}, el("th", { scope: "row" }, name), el("td", {}, v))))))));

  const pre = $("detail").querySelector("section:nth-of-type(2) pre");
  if (pre && scroll) pre.scrollTop = scroll;
  if (hadFocus) replay.focus({ preventScroll: true });
}

async function refreshDetail() {
  const id = selected;
  if (id === null) return renderEmpty();
  try {
    const e = await api(`events/${id}`);
    if (id !== selected) return; // another event was chosen while loading
    renderDetail(e);
    // Events on older pages aren't covered by the list refresh.
    const i = events.findIndex((x) => x.id === id);
    if (i >= 0 && events[i].status !== e.status) {
      events[i] = e;
      renderList();
    }
  } catch (err) {
    if (err.status !== 404) throw err;
    if (id !== selected) return;
    shown = "";
    $("detail").replaceChildren(el("p", { className: "empty muted" }, `Event #${id} doesn’t exist.`));
  }
}

// --- Wiring ---

async function refresh() {
  try {
    await Promise.all([refreshSources(), refreshList()]);
    await refreshDetail();
    $("offline").hidden = true;
  } catch (err) {
    console.error(err);
    $("offline").hidden = false;
  }
}

function select() {
  const id = Number(location.hash.slice(1));
  selected = Number.isInteger(id) && id > 0 ? id : null;
  $("detail").scrollTop = 0;
  renderList();
  return refresh();
}

$("filter").onchange = () => { events = []; hasMore = false; refresh(); };
$("more").onclick = async () => {
  const filter = $("filter").value;
  try {
    const page = await api(eventsURL(events.at(-1).id));
    if (filter !== $("filter").value) return;
    const last = events.at(-1).id;
    events.push(...page.events.filter((e) => e.id < last));
    hasMore = page.has_more;
    renderList();
  } catch {
    $("offline").hidden = false;
  }
};
window.addEventListener("hashchange", select);

(async function poll() {
  if (!document.hidden) await refresh();
  setTimeout(poll, POLL_MS);
})();
select();
