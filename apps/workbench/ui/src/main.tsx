import React, { useEffect, useMemo, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import {
  Background,
  BaseEdge,
  Controls,
  EdgeLabelRenderer,
  MarkerType,
  MiniMap,
  Position,
  ReactFlow,
  type Edge,
  type EdgeProps,
  type Node,
} from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import { layoutTopology, type Topology, type TopologyNode } from "./topology-layout";
import "./style.css";

type Check = { status: string; kind?: string; name?: string; topic?: string; push_endpoint?: string };
type Status = { checked_at: string; services: Record<string, Check>; database: Check; emulator_resources: Record<string, Check> };
type ResourceGroup = { status: "available" | "unknown"; resources: { name: string; topic?: string }[]; error?: string };
type PubSubInventory = { topics: ResourceGroup; subscriptions: ResourceGroup };
type Observation = { consumer: string; event_id: string; event_type: string; contract_version: string; source: string; occurred_at: string; recorded_at: string };
type Page = { observations: Observation[]; sources: Record<string, string>; next_cursor: string | null };
type EventDetail = { event_id: string; sources: Record<string, { status: string; record: Record<string, unknown> | null }> };
type SyntheticTemplate = { id: string; name: string; origin: string; service: string; output_topics?: string[] };
type SyntheticTemplates = { templates: SyntheticTemplate[]; errors: string[] };
type Publication = { status: string; topic: string; message_id: string; event_id: string | null; correlation_id: string | null; causation_id: string | null };
type ObservationSession = {
  session_id: string;
  owner: string;
  status: string;
  topics: string[];
  started_at: string;
  stopped_at: string | null;
  captured_count: number;
  received_count: number;
  filtered_count: number;
  unidentifiable_count: number;
  evicted_count: number;
  last_error: string | null;
  retention_seconds: number;
};
type CapturedMessage = {
  capture_id: string;
  topic: string;
  message_id: string;
  event_id: string | null;
  event_type: string | null;
  correlation_id: string | null;
  causation_id: string | null;
  trace_id: string | null;
  identifiers: Record<string, string>;
  broker_published_at: string | null;
  event_timestamp: string | null;
  observed_at: string;
  message_bytes: number;
  data_omitted: boolean;
};
type CapturedMessageDetail = CapturedMessage & {
  attributes: Record<string, string>;
  message: unknown;
  event_envelope: Record<string, unknown> | null;
  synthetic_payload: unknown;
};
type BenchmarkTemplate = SyntheticTemplate & { topic: string };
type DurationSummary = { sample_count: number; p50_ms: number | null; p90_ms: number | null; p95_ms: number | null };
type BenchmarkTransaction = {
  event_id: string;
  correlation_id: string;
  publication_status: string;
  broker_accepted_at: string | null;
  message_id: string | null;
  publish_latency_ms: number | null;
  output_status: string;
  output_event_id: string | null;
  output_topic: string | null;
  output_observed_at: string | null;
  output_latency_ms: number | null;
  trace_id: string | null;
  duplicate_outputs: number;
  error: string | null;
};
type PerformanceResults = {
  counts: Record<string, number>;
  rates_percent: Record<string, number | null>;
  throughput_per_second: Record<string, number>;
  latency: Record<string, DurationSummary>;
  observation: {
    status: string;
    captured_count: number;
    filtered_count: number;
    unidentifiable_count: number;
    evicted_count: number;
    error_count: number;
    last_error: string | null;
  };
  service_spans: {
    status: string;
    trace_count: number;
    found_trace_count: number;
    not_found_trace_count: number;
    unavailable_trace_count: number;
    spans: Record<string, DurationSummary>;
  };
  transactions: BenchmarkTransaction[];
};
type PerformanceExperiment = {
  experiment_id: string;
  status: string;
  template_id: string;
  request_topic: string;
  output_topics: string[];
  transaction_count: number;
  target_rate_per_second: number;
  publisher_concurrency: number;
  observation_window_seconds: number;
  created_at: string;
  started_at: string | null;
  settled_at: string | null;
  observation_ends_at: string | null;
  observer_session_id: string | null;
  error: string | null;
  results?: PerformanceResults;
};
type FlowNode = Node<{ label: React.ReactNode }>;
type FlowEdge = Edge<{
  label: string;
  description: string;
  points: { x: number; y: number }[];
  labelPosition: { x: number; y: number };
}, "message">;

function MessageEdge({ id, data, markerEnd }: EdgeProps<FlowEdge>) {
  if (!data) throw new Error(`Missing layout data for relationship ${id}`);
  const path = data.points.map((point, index) => `${index === 0 ? "M" : "L"} ${point.x} ${point.y}`).join(" ");
  return <>
    <BaseEdge id={id} path={path} markerEnd={markerEnd} />
    <EdgeLabelRenderer>
      <div className="topology-edge-label" title={data.description} aria-label={data.description} style={{
        transform: `translate(-50%, -50%) translate(${data.labelPosition.x}px, ${data.labelPosition.y}px)`,
      }}>{data.label}</div>
    </EdgeLabelRenderer>
  </>;
}

const edgeTypes = { message: MessageEdge };

async function get<T>(path: string): Promise<T> {
  const response = await fetch(path, { cache: "no-store" });
  if (!response.ok) throw new Error(`Request failed (${response.status})`);
  return response.json() as Promise<T>;
}

function nodeEvidence(node: TopologyNode): string {
  if (node.declared && node.observed) return "Declared · observed";
  if (node.declared) return "Declared";
  return "Runtime discovered";
}

function TopologyView({ topology, onRefresh }: { topology: Topology | null; onRefresh: () => void }) {
  const [selectedId, setSelectedId] = useState("");
  const detailsRef = useRef<HTMLElement>(null);
  const selectedNode = topology?.nodes.find((node) => node.id === selectedId);
  const layout = useMemo(() => topology ? layoutTopology(topology) : null, [topology]);
  const declarations = layout?.hiddenDeclarations.filter((edge) =>
    edge.source === selectedId || edge.target === selectedId) ?? [];
  useEffect(() => { if (detailsRef.current) detailsRef.current.scrollTop = 0; }, [selectedId]);
  const graphNodes = useMemo<FlowNode[]>(() => (layout?.nodes ?? []).map(({ node, position }) => ({
      id: node.id,
      type: "default",
      position,
      sourcePosition: Position.Right,
      targetPosition: Position.Left,
      className: `topology-node topology-node--${node.kind} topology-node--${node.status}`,
      data: {
        label: <button type="button" className="topology-node-content"
          aria-pressed={selectedId === node.id} aria-controls="topology-details"
          aria-label={`${node.name}, ${node.kind}, ${node.status.replaceAll("_", " ")}, ${nodeEvidence(node)}`}
          onClick={(event) => { event.stopPropagation(); setSelectedId(node.id); }}>
          <strong title={node.name}>{node.name}</strong>
          <span>{node.kind} · {node.status.replaceAll("_", " ")}</span>
          <small>{nodeEvidence(node)}</small>
        </button>,
      },
  })), [layout, selectedId]);
  const graphEdges = useMemo<FlowEdge[]>(() => (layout?.edges ?? []).map(({ edge, source, target, label, description, points, labelPosition }) => ({
    id: edge.id,
    source,
    target,
    type: "message",
    className: `topology-edge ${edge.evidence.includes("observed") ? "topology-edge--observed" : "topology-edge--declared"} topology-edge--${edge.status}`,
    markerEnd: { type: MarkerType.ArrowClosed, color: edge.status === "mismatch" ? "var(--edge-warning)" : edge.evidence.includes("observed") ? "var(--edge-observed)" : "var(--edge-declared)" },
    data: { label, description, points, labelPosition },
  })), [layout]);

  return <section className="topology-section" aria-labelledby="topology-heading">
    <div className="section-title">
      <div>
        <h2 id="topology-heading">Local service topology</h2>
        <p className="note">Edges: D = declared, O = observed. Arrows show message direction.</p>
      </div>
      <button onClick={onRefresh}>Refresh topology</button>
    </div>
    {topology && <p className="topology-timestamp">Checked {new Date(topology.checked_at).toLocaleString()}</p>}
    {layout && <div className="infrastructure-status" aria-label="Infrastructure status">
      {layout.infrastructure.map((node) => <button key={node.id} className="infrastructure-button"
        aria-pressed={selectedId === node.id} aria-controls="topology-details" onClick={() => setSelectedId(node.id)}>
        {node.name}: {node.status.replaceAll("_", " ")}
      </button>)}
    </div>}
    {topology && graphNodes.length === 0 && <p>No services or resources are currently declared or discovered.</p>}
    {topology && <div className="topology-layout">
      <div className="topology-canvas" aria-label="Interactive service topology graph">
        <ReactFlow
          key={JSON.stringify([graphNodes.map((node) => node.id), graphEdges.map((edge) => [edge.id, edge.data?.label])])}
          nodes={graphNodes}
          edges={graphEdges}
          edgeTypes={edgeTypes}
          onNodeClick={(_, node) => setSelectedId(node.id)}
          nodesDraggable={false}
          nodesConnectable={false}
          nodesFocusable={false}
          elementsSelectable={false}
          fitView
          fitViewOptions={{ padding: 0.08 }}
          minZoom={0.1}
          maxZoom={1.5}
        >
          <Background color="var(--graph-grid)" gap={24} />
          <Controls />
          <MiniMap pannable zoomable />
        </ReactFlow>
      </div>
      <aside id="topology-details" ref={detailsRef} className="topology-details"
        aria-label="Topology details" aria-live="polite" tabIndex={0}>
        {selectedNode ? <>
          <p className="eyebrow">{selectedNode.kind} · {selectedNode.status.replaceAll("_", " ")}</p>
          <h3>{selectedNode.name}</h3>
          <p className="evidence-label">{nodeEvidence(selectedNode)}</p>
          {declarations.length > 0 && <>
            <h4>Service declarations</h4>
            <ul>{declarations.map((edge) => {
              const service = topology.nodes.find((node) => node.id === edge.source);
              const topic = topology.nodes.find((node) => node.id === edge.target);
              const role = edge.relationship === "consumes" ? "consumption of" : "dead-letter topic";
              return <li key={edge.id}>{service?.name ?? edge.source} declares {role} {topic?.name ?? edge.target}
                {" "}({edge.evidence.join(" + ")}{edge.status === "available" ? "" : ` · ${edge.status.replaceAll("_", " ")}`})</li>;
            })}</ul>
          </>}
          <pre>{JSON.stringify(selectedNode.details, null, 2)}</pre>
        </> : <p>Select a node to inspect its identity, health, discovery evidence, or configuration.</p>}
      </aside>
    </div>}
    {selectedNode?.kind === "topic" && selectedNode.observed &&
      <SyntheticPublisher key={selectedNode.id} topic={selectedNode.id.slice("topic:".length)} />}
  </section>;
}

class SyntheticRequestError extends Error {
  constructor(message: string, readonly status: number) { super(message); }
}

async function syntheticRequest<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(path, { cache: "no-store", ...init });
  const body: unknown = await response.json();
  if (!response.ok) {
    const detail = typeof body === "object" && body !== null && "detail" in body ? String(body.detail) : `Request failed (${response.status})`;
    throw new SyntheticRequestError(detail, response.status);
  }
  return body as T;
}

function SyntheticPublisher({ topic }: { topic: string }) {
  const [available, setAvailable] = useState<SyntheticTemplates | null>(null);
  const [choice, setChoice] = useState("");
  const [template, setTemplate] = useState<Record<string, unknown> | null>(null);
  const [payload, setPayload] = useState("");
  const [error, setError] = useState("");
  const [publication, setPublication] = useState<Publication | null>(null);
  const [loading, setLoading] = useState(false);
  const [submitted, setSubmitted] = useState(false);
  const [generation, setGeneration] = useState(0);
  const selected = choice === "" ? undefined : available?.templates[Number(choice)];

  useEffect(() => {
    const controller = new AbortController();
    const params = new URLSearchParams({ topic });
    syntheticRequest<SyntheticTemplates>(`/api/v1/synthetic/templates?${params}`, { signal: controller.signal })
      .then(setAvailable).catch((failure: unknown) => { if (!controller.signal.aborted) setError(String(failure)); });
    return () => controller.abort();
  }, [topic]);

  useEffect(() => {
    setTemplate(null);
    setPayload("");
    setPublication(null);
    setSubmitted(false);
    setError("");
    if (!selected) return;
    const controller = new AbortController();
    const params = new URLSearchParams({ topic, origin: selected.origin, template_id: selected.id });
    syntheticRequest<Record<string, unknown>>(`/api/v1/synthetic/template?${params}`, { signal: controller.signal })
      .then((message) => { setTemplate(message); setPayload(JSON.stringify(message.payload, null, 2)); })
      .catch((failure: unknown) => { if (!controller.signal.aborted) setError(String(failure)); });
    return () => controller.abort();
  }, [topic, selected, generation]);

  async function publish(event: React.FormEvent) {
    event.preventDefault();
    if (!selected || !template) return;
    let edited: unknown;
    try { edited = JSON.parse(payload) as unknown; }
    catch { setError("Payload must be valid JSON."); return; }
    setLoading(true);
    setSubmitted(true);
    setError("");
    try {
      const result = await syntheticRequest<Publication>("/api/v1/synthetic/publish", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-Workbench-Intent": "synthetic-publication" },
        body: JSON.stringify({ topic, origin: selected.origin, template_id: selected.id, message: { ...template, payload: edited } }),
      });
      setPublication(result);
    } catch (failure) {
      if (failure instanceof SyntheticRequestError && failure.status === 422) {
        setSubmitted(false);
        setError(String(failure));
      } else {
        setError(`${String(failure)}. If broker acceptance is unknown, do not retry blindly.`);
      }
    } finally { setLoading(false); }
  }

  const envelope = template ? Object.fromEntries(Object.entries(template).filter(([key]) => key !== "payload")) : null;
  return <div className="synthetic-panel" aria-labelledby="synthetic-heading">
    <h3 id="synthetic-heading">Publish a synthetic message</h3>
    <p className="note">Local emulator only. Select a service-owned template, inspect or edit its payload, then explicitly publish once. Broker acceptance does not establish delivery or processing.</p>
    <p>Topic: <code>{topic}</code></p>
    {available?.errors.map((message) => <p role="status" key={message}>{message}</p>)}
    {available && available.templates.length === 0 && <p>No synthetic templates are available for this topic.</p>}
    {available && available.templates.length > 0 && <form onSubmit={(event) => void publish(event)}>
      <label htmlFor="synthetic-template">Service template</label>
      <select id="synthetic-template" value={choice} disabled={loading} onChange={(event) => setChoice(event.target.value)}>
        <option value="">Select a template</option>
        {available.templates.map((item, index) => <option value={index} key={`${item.origin}:${item.id}`}>{item.name} — {item.service}</option>)}
      </select>
      {template && <>
        <h4>Message envelope</h4>
        <pre>{JSON.stringify(envelope, null, 2)}</pre>
        <label htmlFor="synthetic-payload">Payload JSON</label>
        <textarea id="synthetic-payload" rows={10} value={payload} disabled={loading || submitted}
          onChange={(event) => setPayload(event.target.value)} spellCheck={false} />
        <div className="synthetic-actions">
          <button type="submit" disabled={loading || submitted}>Publish to local emulator</button>
          <button type="button" disabled={loading} onClick={() => setGeneration((value) => value + 1)}>Prepare new message</button>
        </div>
      </>}
    </form>}
    {error && <p role="alert">{error}</p>}
    {publication && <div role="status">
      <strong>Broker accepted the message.</strong>
      <p>Downstream delivery and processing have not been verified.</p>
      <pre>{JSON.stringify(publication, null, 2)}</pre>
    </div>}
  </div>;
}

function DiagnosticsView({
  status, statusError, inventory, inventoryError, page, detail, filter, eventId, listError,
  detailError, loading, onFilter, onLoadPage, onInspect, onEventId,
}: {
  status: Status | null;
  statusError: string;
  inventory: PubSubInventory | null;
  inventoryError: string;
  page: Page | null;
  detail: EventDetail | null;
  filter: string;
  eventId: string;
  listError: string;
  detailError: string;
  loading: boolean;
  onFilter: (filter: string) => void;
  onLoadPage: (filter: string, cursor?: string) => void;
  onInspect: (id: string) => void;
  onEventId: (id: string) => void;
}) {
  return <>
    <section aria-labelledby="status-heading">
      <div className="section-title"><h2 id="status-heading">Demonstration status</h2><span>{status && `Checked ${new Date(status.checked_at).toLocaleString()}`}</span></div>
      {statusError && <p role="alert">{statusError}</p>}
      {status && <div className="status-grid">
        {Object.entries(status.services).map(([name, check]) => <div className="status-card" key={name}><strong>{name}</strong><span>HTTP liveness: {check.status}</span></div>)}
        <div className="status-card"><strong>PostgreSQL</strong><span>Connection: {status.database.status}</span></div>
        {Object.entries(status.emulator_resources).map(([name, check]) => <div className="status-card" key={name}><strong>{name.replaceAll("_", " ")}</strong><span>Configuration: {check.status}</span>{check.name && <small>{check.name}</small>}{check.topic && <small>Topic: {check.topic}</small>}{check.push_endpoint && <small>Push: {check.push_endpoint}</small>}</div>)}
      </div>}
      <p className="note">Liveness does not verify database processing. Emulator checks only inspect resource configuration.</p>
    </section>
    <section aria-labelledby="pubsub-heading">
      <h2 id="pubsub-heading">Demonstration Pub/Sub inventory</h2>
      {inventoryError && <p role="alert">{inventoryError}</p>}
      {inventory && <>
        <div className="pubsub-grid">
          <div className="pubsub-group">
            <h3>Topics <span className="badge">{inventory.topics.status}</span></h3>
            {inventory.topics.status === "unknown" && <p className="resource-warning" role="status">{inventory.topics.error}; shown results may be incomplete.</p>}
            {inventory.topics.status === "available" && inventory.topics.resources.length === 0 && <p>No topics discovered.</p>}
            <ul className="resource-list">{inventory.topics.resources.map((topic) =>
              <li className="resource-item" key={topic.name}><code>{topic.name}</code></li>
            )}</ul>
          </div>
          <div className="pubsub-group">
            <h3>Subscriptions <span className="badge">{inventory.subscriptions.status}</span></h3>
            {inventory.subscriptions.status === "unknown" && <p className="resource-warning" role="status">{inventory.subscriptions.error}; shown results may be incomplete.</p>}
            {inventory.subscriptions.status === "available" && inventory.subscriptions.resources.length === 0 && <p>No subscriptions discovered.</p>}
            <ul className="resource-list">{inventory.subscriptions.resources.map((subscription) => {
              const resolved = inventory.topics.resources.some((topic) => topic.name === subscription.topic);
              return <li className="resource-item" key={subscription.name}>
                <code>{subscription.name}</code>
                <small>Topic: <code>{subscription.topic}</code>{resolved ? "" : " (unresolved in this inventory)"}</small>
              </li>;
            })}</ul>
          </div>
        </div>
        <p className="note">This is observed emulator configuration only; it does not establish publication, delivery, or consumer processing.</p>
      </>}
    </section>
    <div className="columns">
      <section aria-labelledby="observations-heading">
        <div className="section-title"><h2 id="observations-heading">Consumer observations</h2>
          <label>Consumer <select value={filter} onChange={(event) => onFilter(event.target.value)}><option value="all">All</option><option value="item">Item</option><option value="audit">Audit</option></select></label>
        </div>
        <p className="note">Best-effort database transaction-time sorting, not commit time, global event order, or a complete history. Refresh for new records.</p>
        {listError && <p role="alert">{listError}</p>}
        {page && <>
          <p>Sources: {Object.entries(page.sources).map(([name, value]) => `${name}: ${value}`).join(" · ")}</p>
          {page.observations.length === 0 && <p>No records observed in available sources.</p>}
          <ul className="observations">{page.observations.map((row) => <li key={`${row.consumer}-${row.event_id}`}>
            <button className="observation" onClick={() => onInspect(row.event_id)}>
              <span className="badge">{row.consumer}</span><strong>{row.event_type}</strong><code>{row.event_id}</code>
              <small>Source: {row.source} · Recorded: {row.recorded_at}</small>
            </button></li>)}</ul>
          {page.next_cursor && <button disabled={loading} onClick={() => onLoadPage(filter, page.next_cursor ?? undefined)}>Next page</button>}
        </>}
      </section>
      <section aria-labelledby="detail-heading">
        <h2 id="detail-heading">Event inspection</h2>
        <form onSubmit={(event) => { event.preventDefault(); onInspect(eventId); }}>
          <label htmlFor="event-id">Event UUID</label>
          <div className="search"><input id="event-id" value={eventId} onChange={(event) => onEventId(event.target.value)} required /><button>Inspect</button></div>
        </form>
        <p className="note">A missing record is not proof of failure; an unavailable source is unknown. A stored record does not prove broker acceptance or acknowledgment.</p>
        {detailError && <p role="alert">{detailError}</p>}
        {detail && <div>{Object.entries(detail.sources).map(([consumer, source]) => <article className="detail" key={consumer}>
          <h3>{consumer} <span className="badge">{source.status.replaceAll("_", " ")}</span></h3>
          {source.record && <pre>{JSON.stringify(source.record, null, 2)}</pre>}
        </article>)}</div>}
      </section>
    </div>
  </>;
}

function MessageObservationView() {
  const [inventory, setInventory] = useState<PubSubInventory | null>(null);
  const [inventoryError, setInventoryError] = useState("");
  const [sessions, setSessions] = useState<ObservationSession[]>([]);
  const [selectedSessionId, setSelectedSessionId] = useState("");
  const [selectedTopics, setSelectedTopics] = useState<string[]>([]);
  const [syntheticConfirmed, setSyntheticConfirmed] = useState(false);
  const [identifier, setIdentifier] = useState("");
  const [topicFilter, setTopicFilter] = useState("");
  const [messages, setMessages] = useState<CapturedMessage[]>([]);
  const [detail, setDetail] = useState<CapturedMessageDetail | null>(null);
  const [error, setError] = useState("");
  const [messageError, setMessageError] = useState("");
  const [busy, setBusy] = useState(false);
  const session = sessions.find((item) => item.session_id === selectedSessionId);

  useEffect(() => {
    let cancelled = false;
    get<PubSubInventory>("/api/v1/pubsub/resources")
      .then((result) => { if (!cancelled) { setInventory(result); setInventoryError(""); } })
      .catch((failure: unknown) => { if (!cancelled) setInventoryError(String(failure)); });
    get<{ sessions: ObservationSession[] }>("/api/v1/observation-sessions")
      .then((result) => {
        if (cancelled) return;
        setSessions(result.sessions);
        setSelectedSessionId((current) =>
          result.sessions.find((item) => item.status !== "stopped")?.session_id
          ?? (result.sessions.some((item) => item.session_id === current) ? current : result.sessions[0]?.session_id ?? ""),
        );
      })
      .catch((failure: unknown) => { if (!cancelled) setError(String(failure)); });
    return () => { cancelled = true; };
  }, []);

  useEffect(() => {
    if (!selectedSessionId) { setMessages([]); return; }
    let cancelled = false;
    async function refresh() {
      try {
        const sessionResult = await get<{ sessions: ObservationSession[] }>("/api/v1/observation-sessions");
        if (cancelled) return;
        setSessions(sessionResult.sessions);
        const params = new URLSearchParams({ limit: "200" });
        if (identifier) params.set("identifier", identifier);
        if (topicFilter) params.set("topic", topicFilter);
        const page = await get<{ messages: CapturedMessage[] }>(
          `/api/v1/observation-sessions/${encodeURIComponent(selectedSessionId)}/messages?${params}`,
        );
        if (!cancelled) { setMessages(page.messages); setMessageError(""); }
      } catch (failure) {
        if (!cancelled) setMessageError(String(failure));
      }
    }
    void refresh();
    const timer = session?.status === "running" || session?.status === "stopping"
      ? window.setInterval(() => void refresh(), 1000)
      : undefined;
    return () => { cancelled = true; if (timer !== undefined) window.clearInterval(timer); };
  }, [selectedSessionId, identifier, topicFilter, session?.status]);

  async function start() {
    setBusy(true);
    setError("");
    try {
      const started = await syntheticRequest<ObservationSession>("/api/v1/observation-sessions", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ topics: selectedTopics, synthetic_data_confirmed: syntheticConfirmed }),
      });
      setSessions((current) => [started, ...current.filter((item) => item.session_id !== started.session_id)]);
      setSelectedSessionId(started.session_id);
      setDetail(null);
    } catch (failure) { setError(String(failure)); }
    finally { setBusy(false); }
  }

  async function stop() {
    if (!session) return;
    setBusy(true);
    setError("");
    try {
      const stopped = await syntheticRequest<ObservationSession>(
        `/api/v1/observation-sessions/${encodeURIComponent(session.session_id)}/stop`,
        { method: "POST" },
      );
      setSessions((current) => current.map((item) => item.session_id === stopped.session_id ? stopped : item));
      setSyntheticConfirmed(false);
    } catch (failure) { setError(String(failure)); }
    finally { setBusy(false); }
  }

  async function clearSession() {
    if (!session || session.status !== "stopped") return;
    setBusy(true);
    setError("");
    try {
      await syntheticRequest(
        `/api/v1/observation-sessions/${encodeURIComponent(session.session_id)}`,
        { method: "DELETE" },
      );
      setSessions((current) => current.filter((item) => item.session_id !== session.session_id));
      setSelectedSessionId("");
      setMessages([]);
      setDetail(null);
      setSyntheticConfirmed(false);
    } catch (failure) { setError(String(failure)); }
    finally { setBusy(false); }
  }

  async function inspect(captureId: string) {
    if (!session) return;
    setError("");
    try {
      setDetail(await syntheticRequest<CapturedMessageDetail>(
        `/api/v1/observation-sessions/${encodeURIComponent(session.session_id)}/messages/${encodeURIComponent(captureId)}`,
      ));
    } catch (failure) { setDetail(null); setError(String(failure)); }
  }

  function toggleTopic(topic: string) {
    setSelectedTopics((current) =>
      current.includes(topic) ? current.filter((item) => item !== topic) : [...current, topic],
    );
  }

  const active = sessions.some((item) => item.status !== "stopped");
  return <section aria-labelledby="message-observation-heading">
    <div className="section-title">
      <div>
        <h2 id="message-observation-heading">Local message observation</h2>
        <p className="note">Select discovered topics, then explicitly start a bounded, Workbench-owned capture session.</p>
      </div>
    </div>
    <p className="note">Observation uses separate pull subscriptions created before capture starts. Only synthetic, non-sensitive data is permitted; confirm this for every selected topic. Broker publication time, event occurrence time, and Workbench observation time are distinct. Observation does not establish service processing or execution duration.</p>
    {inventoryError && <p role="alert">{inventoryError}</p>}
    {error && <p role="alert">{error}</p>}
    {inventory && <>
      {inventory.topics.status === "unknown" && <p role="alert">{inventory.topics.error ?? "Topic discovery is unavailable."}</p>}
      {inventory.topics.status === "available" && inventory.topics.resources.length === 0 && <p>No local topics discovered.</p>}
      <fieldset className="observation-topics" disabled={active || busy || inventory.topics.status !== "available"}>
        <legend>Discovered local topics</legend>
        {inventory.topics.resources.map((item) => <label className="topic-choice" key={item.name}>
          <input type="checkbox" checked={selectedTopics.includes(item.name)} onChange={() => toggleTopic(item.name)} />
          <code>{item.name}</code>
        </label>)}
      </fieldset>
      <label className="synthetic-confirmation">
        <input type="checkbox" checked={syntheticConfirmed} disabled={active || busy}
          onChange={(event) => setSyntheticConfirmed(event.target.checked)} />
        I confirm every selected topic contains only explicitly permitted synthetic, non-sensitive data.
      </label>
      <div className="synthetic-actions">
        <button onClick={() => void start()}
          disabled={busy || active || selectedTopics.length === 0 || !syntheticConfirmed}>
          Start observation
        </button>
        {session && session.owner === "developer" && session.status !== "stopped" && <button onClick={() => void stop()} disabled={busy}>
          {session.status === "cleanup_required" ? "Retry stop and cleanup" : "Stop observation"}
        </button>}
        {session && session.owner === "developer" && session.status === "stopped" && <button onClick={() => void clearSession()} disabled={busy}>
          Clear retained session
        </button>}
      </div>
    </>}
    {sessions.length > 0 && <div className="observation-session-select">
      <label htmlFor="observation-session">Session</label>
      <select id="observation-session" value={selectedSessionId}
        onChange={(event) => { setSelectedSessionId(event.target.value); setDetail(null); }}>
        {sessions.map((item) => <option key={item.session_id} value={item.session_id}>
          {item.status} · {new Date(item.started_at).toLocaleString()} · {item.session_id}
        </option>)}
      </select>
    </div>}
    {session && <div className="observation-session" aria-live="polite">
      <p><strong>Status:</strong> {session.status} · <strong>Captured:</strong> {session.captured_count}
        {" "}of {session.received_count} received
        {session.evicted_count > 0 && ` · ${session.evicted_count} oldest capture(s) evicted`}
      </p>
      {session.last_error && <p role="alert">{session.last_error}</p>}
      {session.owner === "performance_benchmark" && <p className="note">Managed by the performance experiment; stop or clear it from that view.</p>}
      <p><strong>Topics:</strong> {session.topics.map((item) => <code key={item}>{item} </code>)}</p>
      <p className="note">Retained in Workbench memory for up to {Math.round(session.retention_seconds / 60)} minutes after stopping, with a 200-message capture limit. Restarting the Workbench clears retained session data.</p>
    </div>}
    {session && <>
      <div className="observation-filters">
        <label htmlFor="observation-identifier">Exact message, event, correlation, causation, trace, or payload identifier</label>
        <input id="observation-identifier" value={identifier} onChange={(event) => setIdentifier(event.target.value)}
          placeholder="Paste an identifier from a captured message" />
        <label htmlFor="observation-topic-filter">Topic</label>
        <select id="observation-topic-filter" value={topicFilter} onChange={(event) => setTopicFilter(event.target.value)}>
          <option value="">All session topics</option>
          {session.topics.map((item) => <option key={item} value={item}>{item}</option>)}
        </select>
      </div>
      {messageError && <p role="alert">{messageError}</p>}
      <div className="captured-message-layout">
        <section aria-labelledby="captured-messages-heading">
          <h3 id="captured-messages-heading">Captured messages</h3>
          {messages.length === 0 && <p>No messages captured for these filters.</p>}
          <ul className="observations">{messages.map((item) => <li key={item.capture_id}>
            <article className="captured-message">
              <button onClick={() => void inspect(item.capture_id)}>
                <strong>{item.event_type ?? "Message"}</strong>
                <code>{item.topic}</code>
                <small>Broker published: {item.broker_published_at ?? "not supplied"}</small>
                <small>Event occurred: {item.event_timestamp ?? "not supplied"}</small>
                <small>Observed: {new Date(item.observed_at).toLocaleString()}</small>
              </button>
              <div className="identifier-list">
                <button className="identifier-chip" onClick={() => setIdentifier(item.message_id)}>
                  Pub/Sub message_id: {item.message_id || "not supplied"}
                </button>
                {Object.entries(item.identifiers).map(([name, value]) => <button className="identifier-chip"
                  key={`${name}:${value}`} onClick={() => setIdentifier(value)}>{name}: {value}</button>)}
                {item.trace_id && <button className="identifier-chip" onClick={() => setIdentifier(item.trace_id ?? "")}>
                  trace_id: {item.trace_id}
                </button>}
              </div>
            </article>
          </li>)}</ul>
        </section>
        <section aria-labelledby="captured-message-detail-heading">
          <h3 id="captured-message-detail-heading">Message inspection</h3>
          {!detail && <p>Select a captured message to inspect its envelope and synthetic payload.</p>}
          {detail && <>
            <dl className="observation-timestamps">
              <dt>Broker published</dt><dd>{detail.broker_published_at ?? "not supplied"}</dd>
              <dt>Event occurred</dt><dd>{detail.event_timestamp ?? "not supplied"}</dd>
              <dt>Observed by Workbench</dt><dd>{detail.observed_at}</dd>
              <dt>Distributed trace</dt><dd>{detail.trace_id
                ? <a href={`http://127.0.0.1:16686/trace/${detail.trace_id}`} target="_blank" rel="noopener noreferrer">
                    {detail.trace_id} · Open Jaeger
                  </a>
                : "No valid trace context"}</dd>
            </dl>
            {detail.data_omitted && <p className="resource-warning">Message data omitted because it exceeds the per-message capture limit ({detail.message_bytes} bytes).</p>}
            <h4>Event envelope</h4>
            <pre>{JSON.stringify(detail.event_envelope ?? detail.message, null, 2)}</pre>
            <h4>Synthetic payload</h4>
            <pre>{JSON.stringify(detail.synthetic_payload, null, 2)}</pre>
            {Object.keys(detail.attributes).length > 0 && <>
              <h4>Pub/Sub attributes</h4><pre>{JSON.stringify(detail.attributes, null, 2)}</pre>
            </>}
          </>}
        </section>
      </div>
    </>}
  </section>;
}

function PerformanceBenchmarkView() {
  const [templates, setTemplates] = useState<BenchmarkTemplate[]>([]);
  const [templateChoice, setTemplateChoice] = useState("");
  const [transactionCount, setTransactionCount] = useState("10");
  const [targetRate, setTargetRate] = useState("1");
  const [concurrency, setConcurrency] = useState("1");
  const [observationWindow, setObservationWindow] = useState("10");
  const [syntheticConfirmed, setSyntheticConfirmed] = useState(false);
  const [experiments, setExperiments] = useState<PerformanceExperiment[]>([]);
  const [selectedId, setSelectedId] = useState("");
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  const selectedTemplate = templates[Number(templateChoice)];
  const active = experiments.find((item) =>
    !["completed", "stopped", "failed"].includes(item.status),
  );
  const selected = experiments.find((item) => item.experiment_id === selectedId) ?? active ?? experiments[0];

  async function refreshExperiments() {
    try {
      const result = await syntheticRequest<{ experiments: PerformanceExperiment[] }>(
        "/api/v1/performance-experiments",
      );
      setExperiments(result.experiments);
      setSelectedId((current) =>
        result.experiments.some((item) => item.experiment_id === current)
          ? current
          : result.experiments[0]?.experiment_id ?? "",
      );
      setError("");
    } catch (failure) { setError(String(failure)); }
  }

  useEffect(() => {
    let cancelled = false;
    async function loadTemplates() {
      try {
        const resources = await syntheticRequest<PubSubInventory>("/api/v1/pubsub/resources");
        if (resources.topics.status !== "available") throw new Error("Local topic discovery is unavailable.");
        const groups = await Promise.all(resources.topics.resources.map(async ({ name }) => {
          const params = new URLSearchParams({ topic: name });
          const result = await syntheticRequest<SyntheticTemplates>(
            `/api/v1/synthetic/templates?${params}`,
          );
          return result.templates.map((item) => ({ ...item, topic: name }));
        }));
        if (!cancelled) setTemplates(groups.flat());
      } catch (failure) {
        if (!cancelled) setError(String(failure));
      }
    }
    void loadTemplates();
    void refreshExperiments();
    return () => { cancelled = true; };
  }, []);

  useEffect(() => {
    if (!active) return;
    const timer = window.setInterval(() => void refreshExperiments(), 1000);
    return () => window.clearInterval(timer);
  }, [active?.experiment_id, active?.status]);

  async function start(event: React.FormEvent) {
    event.preventDefault();
    if (!selectedTemplate) return;
    setBusy(true);
    setError("");
    try {
      const started = await syntheticRequest<PerformanceExperiment>("/api/v1/performance-experiments", {
        method: "POST",
        headers: { "Content-Type": "application/json", "X-Workbench-Intent": "synthetic-benchmark" },
        body: JSON.stringify({
          origin: selectedTemplate.origin,
          template_id: selectedTemplate.id,
          request_topic: selectedTemplate.topic,
          transaction_count: Number(transactionCount),
          target_rate_per_second: Number(targetRate),
          publisher_concurrency: Number(concurrency),
          observation_window_seconds: Number(observationWindow),
          synthetic_data_confirmed: syntheticConfirmed,
        }),
      });
      setExperiments((current) => [started, ...current]);
      setSelectedId(started.experiment_id);
      setSyntheticConfirmed(false);
    } catch (failure) { setError(String(failure)); }
    finally { setBusy(false); }
  }

  async function stop() {
    if (!active) return;
    setBusy(true);
    setError("");
    try {
      const result = await syntheticRequest<PerformanceExperiment>(
        `/api/v1/performance-experiments/${encodeURIComponent(active.experiment_id)}/stop`,
        { method: "POST" },
      );
      setExperiments((current) => current.map((item) =>
        item.experiment_id === result.experiment_id ? result : item,
      ));
    } catch (failure) { setError(String(failure)); }
    finally { setBusy(false); }
  }

  async function clear() {
    if (!selected || !["completed", "stopped", "failed"].includes(selected.status)) return;
    setBusy(true);
    setError("");
    try {
      await syntheticRequest(
        `/api/v1/performance-experiments/${encodeURIComponent(selected.experiment_id)}`,
        { method: "DELETE" },
      );
      setExperiments((current) => current.filter((item) => item.experiment_id !== selected.experiment_id));
      setSelectedId("");
    } catch (failure) { setError(String(failure)); }
    finally { setBusy(false); }
  }

  function durationText(value: DurationSummary): string {
    return `n=${value.sample_count} · p50 ${value.p50_ms ?? "—"} ms · p90 ${value.p90_ms ?? "—"} ms · p95 ${value.p95_ms ?? "—"} ms`;
  }

  return <section aria-labelledby="performance-benchmark-heading">
    <h2 id="performance-benchmark-heading">Synthetic performance experiment</h2>
    <p className="note">
      Local emulator only. The Workbench publishes fresh service-owned synthetic requests and observes
      correlated output using its own temporary subscriptions. Broker acceptance, observed output,
      and service spans are separate evidence. This is not a production load test.
    </p>
    {error && <p role="alert">{error}</p>}
    <form className="benchmark-form" onSubmit={(event) => void start(event)}>
      <label htmlFor="benchmark-template">Service-owned request template</label>
      <select id="benchmark-template" value={templateChoice} disabled={busy || Boolean(active)}
        onChange={(event) => setTemplateChoice(event.target.value)}>
        <option value="">Select a template</option>
        {templates.map((item, index) => <option value={index} key={`${item.origin}:${item.id}:${item.topic}`}>
          {item.name} — {item.service} ({item.topic}; outputs: {(item.output_topics ?? []).join(", ") || "none declared"})
        </option>)}
      </select>
      <label htmlFor="benchmark-count">Transaction count (1–100)</label>
      <input id="benchmark-count" type="number" min="1" max="100" value={transactionCount}
        disabled={busy || Boolean(active)} onChange={(event) => setTransactionCount(event.target.value)} />
      <label htmlFor="benchmark-rate">Target publications per second (greater than 0, max 10)</label>
      <input id="benchmark-rate" type="number" min="0" max="10" step="any" required value={targetRate}
        disabled={busy || Boolean(active)} onChange={(event) => {
          event.target.setCustomValidity(event.target.valueAsNumber === 0 ? "Target rate must be greater than 0." : "");
          setTargetRate(event.target.value);
        }} />
      <label htmlFor="benchmark-concurrency">Publisher concurrency (1–4)</label>
      <input id="benchmark-concurrency" type="number" min="1" max="4" value={concurrency}
        disabled={busy || Boolean(active)} onChange={(event) => setConcurrency(event.target.value)} />
      <label htmlFor="benchmark-window">Output-observation window after publishers settle (1–60 seconds)</label>
      <input id="benchmark-window" type="number" min="1" max="60" value={observationWindow}
        disabled={busy || Boolean(active)} onChange={(event) => setObservationWindow(event.target.value)} />
      <label className="synthetic-confirmation">
        <input type="checkbox" checked={syntheticConfirmed} disabled={busy || Boolean(active)}
          onChange={(event) => setSyntheticConfirmed(event.target.checked)} />
        I confirm the benchmark request and output topics contain only permitted synthetic, non-sensitive data.
      </label>
      <div className="synthetic-actions">
        <button type="submit" disabled={busy || Boolean(active) || !selectedTemplate || !syntheticConfirmed}>
          Start experiment
        </button>
        {active && <button type="button" disabled={busy} onClick={() => void stop()}>
          Stop experiment
        </button>}
      </div>
    </form>
    {experiments.length > 0 && <div className="benchmark-session-select">
      <label htmlFor="benchmark-experiment">Experiment</label>
      <select id="benchmark-experiment" value={selected?.experiment_id ?? ""}
        onChange={(event) => setSelectedId(event.target.value)}>
        {experiments.map((item) => <option key={item.experiment_id} value={item.experiment_id}>
          {item.status} · {new Date(item.created_at).toLocaleString()} · {item.experiment_id}
        </option>)}
      </select>
      {selected && <div className="benchmark-result">
        <p><strong>Status:</strong> {selected.status} · <strong>Window:</strong> {selected.observation_window_seconds}s
          {selected.error ? ` · ${selected.error}` : ""}
        </p>
        {selected.results && <>
          <h3>Transaction counts</h3>
          <dl className="benchmark-metrics">{Object.entries(selected.results.counts).map(([name, value]) =>
            <React.Fragment key={name}><dt>{name.replaceAll("_", " ")}</dt><dd>{value}</dd></React.Fragment>,
          )}</dl>
          <h3>Success and completion rates</h3>
          <dl className="benchmark-metrics">{Object.entries(selected.results.rates_percent).map(([name, value]) =>
            <React.Fragment key={name}><dt>{name.replaceAll("_", " ")}</dt>
              <dd>{value === null ? "—" : `${value}%`}</dd></React.Fragment>,
          )}</dl>
          <h3>Throughput</h3>
          <dl className="benchmark-metrics">{Object.entries(selected.results.throughput_per_second).map(([name, value]) =>
            <React.Fragment key={name}><dt>{name.replaceAll("_", " ")}</dt><dd>{value}</dd></React.Fragment>,
          )}</dl>
          <h3>Latency percentiles</h3>
          <ul>{Object.entries(selected.results.latency).map(([name, value]) =>
            <li key={name}>{name.replaceAll("_", " ")}: {durationText(value)}</li>,
          )}</ul>
          <h3>Observation quality</h3>
          <p>{selected.results.observation.status} · captured {selected.results.observation.captured_count}
            {" "}· filtered {selected.results.observation.filtered_count}
            {" "}· unidentifiable {selected.results.observation.unidentifiable_count}
            {" "}· evicted {selected.results.observation.evicted_count}
            {" "}· errors {selected.results.observation.error_count}
            {selected.results.observation.last_error ? ` · ${selected.results.observation.last_error}` : ""}
          </p>
          <h3>Available service spans</h3>
          <p>{selected.results.service_spans.status} · {selected.results.service_spans.found_trace_count}
            {" "}of {selected.results.service_spans.trace_count} traces found; {selected.results.service_spans.unavailable_trace_count} unavailable
          </p>
          {Object.entries(selected.results.service_spans.spans).length > 0
            ? <ul>{Object.entries(selected.results.service_spans.spans).map(([name, value]) =>
              <li key={name}>{name}: {durationText(value)}</li>,
            )}</ul>
            : <p>No service-span durations are available for this experiment.</p>}
          <h3>Transactions</h3>
          <div className="benchmark-table-wrap"><table className="benchmark-table">
            <thead><tr><th>Request event</th><th>Publication</th><th>Publish latency</th>
              <th>Output</th><th>Output latency</th><th>Duplicates</th></tr></thead>
            <tbody>{selected.results.transactions.map((item) => <tr key={item.event_id}>
              <td><code>{item.event_id}</code></td>
              <td>{item.publication_status}</td>
              <td>{item.publish_latency_ms === null ? "—" : `${item.publish_latency_ms.toFixed(3)} ms`}</td>
              <td>{item.output_status}{item.output_topic ? ` · ${item.output_topic}` : ""}</td>
              <td>{item.output_latency_ms === null ? "—" : `${item.output_latency_ms.toFixed(3)} ms`}</td>
              <td>{item.duplicate_outputs}</td>
            </tr>)}</tbody>
          </table></div>
        </>}
        {selected.status === "completed" || selected.status === "stopped" || selected.status === "failed"
          ? <button disabled={busy} onClick={() => void clear()}>Clear retained experiment</button>
          : null}
      </div>}
    </div>}
  </section>;
}

function App() {
  const [topology, setTopology] = useState<Topology | null>(null);
  const [topologyError, setTopologyError] = useState("");
  const [tab, setTab] = useState<"topology" | "diagnostics" | "observation" | "benchmark">("topology");
  const [status, setStatus] = useState<Status | null>(null);
  const [inventory, setInventory] = useState<PubSubInventory | null>(null);
  const [page, setPage] = useState<Page | null>(null);
  const [detail, setDetail] = useState<EventDetail | null>(null);
  const [filter, setFilter] = useState("all");
  const [eventId, setEventId] = useState("");
  const [statusError, setStatusError] = useState("");
  const [inventoryError, setInventoryError] = useState("");
  const [listError, setListError] = useState("");
  const [detailError, setDetailError] = useState("");
  const [loading, setLoading] = useState(false);
  const diagnosticsLoaded = useRef(false);
  const listRequest = useRef(0);
  const detailRequest = useRef(0);
  const inventoryRequest = useRef(0);

  async function refreshTopology() {
    try { setTopology(await get<Topology>("/api/v1/topology")); setTopologyError(""); }
    catch (error) { setTopology(null); setTopologyError(String(error)); }
  }
  async function refreshStatus() {
    try { setStatus(await get<Status>("/api/v1/status")); setStatusError(""); }
    catch (error) { setStatus(null); setStatusError(String(error)); }
  }
  async function refreshInventory() {
    const request = ++inventoryRequest.current;
    try {
      const result = await get<PubSubInventory>("/api/v1/pubsub/resources");
      if (request === inventoryRequest.current) { setInventory(result); setInventoryError(""); }
    } catch (error) {
      if (request === inventoryRequest.current) { setInventory(null); setInventoryError(String(error)); }
    }
  }
  async function loadPage(selected: string, cursor?: string) {
    const request = ++listRequest.current;
    setLoading(true);
    try {
      const params = new URLSearchParams({ consumer: selected });
      if (cursor) params.set("cursor", cursor);
      const result = await get<Page>(`/api/v1/observations?${params}`);
      if (request !== listRequest.current) return;
      setPage(result);
      setListError("");
    } catch (error) { if (request === listRequest.current) { setPage(null); setListError(String(error)); } }
    finally { if (request === listRequest.current) setLoading(false); }
  }
  async function inspect(id: string) {
    const request = ++detailRequest.current;
    setEventId(id);
    setDetail(null);
    try {
      const result = await get<EventDetail>(`/api/v1/events/${encodeURIComponent(id)}`);
      if (request === detailRequest.current) { setDetail(result); setDetailError(""); }
    }
    catch (error) { if (request === detailRequest.current) { setDetail(null); setDetailError(String(error)); } }
  }
  function refreshDiagnostics() {
    diagnosticsLoaded.current = true;
    void refreshStatus();
    void refreshInventory();
    void loadPage(filter);
  }

  useEffect(() => { void refreshTopology(); }, []);
  useEffect(() => {
    if (tab === "diagnostics" && !diagnosticsLoaded.current) refreshDiagnostics();
  }, [tab]);

  return <main>
    <header>
      <div>
        <p className="eyebrow">LOCAL DEVELOPMENT</p>
        <h1>Event Platform Workbench</h1>
        <p>Explore service declarations, observed health, and live messaging topology.</p>
      </div>
      <button className={tab === "topology" ? "header-refresh--topology" : undefined} onClick={() => tab === "topology" ? void refreshTopology() : refreshDiagnostics()}>Refresh</button>
    </header>
    <nav className="workbench-tabs" aria-label="Workbench views">
      <button aria-pressed={tab === "topology"} onClick={() => setTab("topology")}>Service topology</button>
      <button aria-pressed={tab === "observation"} onClick={() => setTab("observation")}>Message observation</button>
      <button aria-pressed={tab === "benchmark"} onClick={() => setTab("benchmark")}>Performance experiment</button>
      <button aria-pressed={tab === "diagnostics"} onClick={() => setTab("diagnostics")}>Demonstration diagnostics</button>
    </nav>
    {tab === "topology" ? <>
      {topologyError && <p role="alert">{topologyError}</p>}
      <TopologyView topology={topology} onRefresh={() => void refreshTopology()} />
      <p className="note">A declared relationship is not proof of message activity. Health is an independent liveness observation.</p>
    </> : tab === "observation" ? <MessageObservationView /> : tab === "benchmark"
      ? <PerformanceBenchmarkView /> : <DiagnosticsView
      status={status}
      statusError={statusError}
      inventory={inventory}
      inventoryError={inventoryError}
      page={page}
      detail={detail}
      filter={filter}
      eventId={eventId}
      listError={listError}
      detailError={detailError}
      loading={loading}
      onFilter={(value) => { setFilter(value); void loadPage(value); }}
      onLoadPage={(selected, cursor) => void loadPage(selected, cursor)}
      onInspect={(id) => void inspect(id)}
      onEventId={(id) => { setEventId(id); setDetail(null); detailRequest.current++; }}
    />}
  </main>;
}

createRoot(document.getElementById("root")!).render(<React.StrictMode><App /></React.StrictMode>);
