"use strict";

// Stands in for the server so the real UI can run as a static page. It follows
// the rules in internal/inbox: only temporary failures are retried, three
// times, and a manual replay is sent once and replaces a waiting retry.
(() => {
  const RETRY_MS = [4000, 8000, 16000]; // the real defaults are 10s, 1m and 10m
  const TARGET = "https://api.example.com/webhooks";
  let targetUp = true;
  let nextEvent = 1;
  let nextAttempt = 1;
  const events = []; // oldest first

  const samples = [
    { source: "github", headers: { "X-GitHub-Event": ["push"], "User-Agent": ["GitHub-Hookshot/demo"] },
      body: { ref: "refs/heads/main", repository: { full_name: "acme/shop" }, commits: [{ message: "Fix rounding in cart total", added: [], modified: ["cart.go"] }] } },
    { source: "stripe", headers: { "User-Agent": ["Stripe/1.0"] },
      body: { id: "evt_demo_paid", type: "invoice.paid", data: { object: { customer: "cus_demo", amount_paid: 24900, currency: "dkk" } } } },
    { source: "github", headers: { "X-GitHub-Event": ["pull_request"], "User-Agent": ["GitHub-Hookshot/demo"] },
      body: { action: "opened", number: 42, pull_request: { title: "Add order export", draft: false } } },
    { source: "stripe", headers: { "User-Agent": ["Stripe/1.0"] },
      body: { id: "evt_demo_refund", type: "charge.refunded", data: { object: { amount_refunded: 9900, currency: "dkk", reason: "requested_by_customer" } } } },
  ];

  const hex = (n) => Array.from(crypto.getRandomValues(new Uint8Array(n)), (b) => b.toString(16).padStart(2, "0")).join("");

  function addEvent(at) {
    const sample = samples[(nextEvent - 1) % samples.length];
    const body = JSON.stringify(sample.body);
    const signature = sample.source === "github"
      ? { "X-Hub-Signature-256": [`sha256=${hex(32)}`] }
      : { "Stripe-Signature": [`t=${Math.floor(at / 1000)},v1=${hex(32)}`] };
    const event = {
      id: nextEvent++, source_id: sample.source, received_at: at, body_size: new Blob([body]).size,
      host: "hooks.example.com", raw_query: "", remote_addr: "203.0.113.10:51234",
      headers: { "Content-Type": ["application/json"], ...sample.headers, ...signature },
      body, body_truncated: false, attempts: [], // newest first
    };
    events.push(event);
    return event;
  }

  function addAttempt(event, trigger, at) {
    const attempt = {
      id: nextAttempt++, trigger, state: "pending", available_at: at, started_at: null,
      finished_at: null, target_url: null, response_status: null, response_body: "", error: null,
    };
    event.attempts.unshift(attempt);
    return attempt;
  }

  function finish(attempt, up, at) {
    Object.assign(attempt, {
      state: up ? "succeeded" : "failed", finished_at: at, target_url: TARGET,
      response_status: up ? 200 : 503, response_body: up ? '{"received":true}' : '{"error":"service unavailable"}',
    });
  }

  function queue(event, trigger, delay = 0) {
    const attempt = addAttempt(event, trigger, Date.now() + delay);
    setTimeout(() => {
      if (!event.attempts.includes(attempt)) return; // replaced by a replay
      attempt.state = "in_progress";
      attempt.started_at = Date.now();
      setTimeout(() => {
        finish(attempt, targetUp, Date.now());
        const retries = event.attempts.filter((a) => a.trigger === "retry").length;
        if (attempt.state === "failed" && trigger !== "replay" && event.attempts[0] === attempt && retries < RETRY_MS.length) {
          queue(event, "retry", RETRY_MS[retries]);
        }
      }, 150 + Math.random() * 250);
    }, delay);
    return attempt;
  }

  function replay(event) {
    event.attempts = event.attempts.filter((a) => !(a.trigger === "retry" && a.state === "pending"));
    return queue(event, "replay");
  }

  // A little history, ending with an event that ran out of retries.
  const start = Date.now();
  for (let i = 0; i < 6; i++) {
    const at = start - (6 - i) * 11 * 60000;
    const event = addEvent(at);
    const down = i === 5;
    let t = at;
    for (const [trigger, wait] of down ? [["ingest", 0], ["retry", 4000], ["retry", 8000], ["retry", 16000]] : [["ingest", 0]]) {
      t += wait;
      const attempt = addAttempt(event, trigger, t);
      attempt.started_at = t;
      t += 90 + i * 23;
      finish(attempt, !down, t);
    }
  }

  const summary = (e) => ({
    id: e.id, source_id: e.source_id, received_at: e.received_at, body_size: e.body_size,
    status: e.attempts[0].state, trigger: e.attempts[0].trigger, response_status: e.attempts[0].response_status,
  });

  function route(path, method) {
    const url = new URL(path, "http://demo/");
    if (url.pathname === "/sources") {
      return [200, { sources: ["github", "stripe"].map((id) => ({ id, target_url: TARGET, created_at: start })) }];
    }
    if (url.pathname === "/events") {
      const source = url.searchParams.get("source_id");
      const before = Number(url.searchParams.get("before")) || Infinity;
      const found = events.filter((e) => (!source || e.source_id === source) && e.id < before).reverse();
      return [200, { events: found.slice(0, 50).map(summary), has_more: found.length > 50 }];
    }
    const [, id, action] = url.pathname.match(/^\/events\/(\d+)(\/replay)?$/) ?? [];
    const event = events.find((e) => e.id === Number(id));
    if (!event) return [404, { error: "unknown event" }];
    if (action && method === "POST") return [202, { event_id: event.id, attempt_id: replay(event).id }];
    return [200, { ...event, ...summary(event) }];
  }

  window.fetch = async (path, { method = "GET" } = {}) => {
    const [status, data] = route(path, method);
    return new Response(JSON.stringify(data), { status, headers: { "Content-Type": "application/json" } });
  };

  // --- Demo controls ---

  const bar = document.createElement("div");
  bar.id = "demo";
  const note = document.createElement("span");
  note.textContent = "Demo with simulated data. Nothing leaves your browser.";
  const label = document.createElement("label");
  const toggle = document.createElement("input");
  toggle.type = "checkbox";
  toggle.checked = true;
  toggle.onchange = () => { targetUp = toggle.checked; };
  label.append(toggle, "Target is up");
  const send = document.createElement("button");
  send.textContent = "Send test webhook";
  send.onclick = () => {
    const event = addEvent(Date.now());
    queue(event, "ingest");
    location.hash = event.id;
  };
  bar.append(note, label, send);
  document.body.prepend(bar);
  if (!location.hash) history.replaceState(null, "", `#${events.at(-1).id}`);
})();
