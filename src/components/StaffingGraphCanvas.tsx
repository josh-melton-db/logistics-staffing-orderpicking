import { useEffect, useMemo, useRef } from "react";
import cytoscape, { type Core, type ElementDefinition, type EventObject } from "cytoscape";
import dagre from "cytoscape-dagre";
import type { StaffingPayload } from "@/lib/api";

cytoscape.use(dagre);

function formatShift(date: string, shift: string) {
  const day = new Date(`${date}T12:00:00`).toLocaleDateString("en-US", { weekday: "short", month: "short", day: "numeric" });
  const window = shift === "AM" ? "Morning" : shift === "PM" ? "Afternoon" : "Night";
  return `${day} ${window}`;
}

interface StaffingGraphCanvasProps {
  data: StaffingPayload;
  selectedRequirementIds: Set<string>;
  roleFilter: string;
  search: string;
  selectedId: string | null;
  onSelect: (id: string | null, kind: "requirement" | "worker" | "assignment" | null) => void;
}

export default function StaffingGraphCanvas({
  data,
  selectedRequirementIds,
  roleFilter,
  search,
  selectedId,
  onSelect,
}: StaffingGraphCanvasProps) {
  const containerRef = useRef<HTMLDivElement>(null);
  const cyRef = useRef<Core | null>(null);

  const elements = useMemo(() => {
    const lowerSearch = search.trim().toLowerCase();
    const baseRequirements = data.coverage
      .filter((req) => selectedRequirementIds.has(req.requirement_id))
      .filter((req) => roleFilter === "All" || req.role === roleFilter);
    const focusRequirementId = selectedId?.startsWith("req:") ? selectedId.replace("req:", "") : null;
    const focusWorkerId = selectedId?.startsWith("worker:") ? selectedId.replace("worker:", "") : null;
    const edgeParts = selectedId?.startsWith("edge:") ? selectedId.split(":") : null;
    const edgeRequirementId = edgeParts?.[1] ?? null;
    const edgeWorkerId = edgeParts?.[2] ?? null;
    const focusedRequirementIds = new Set([focusRequirementId, edgeRequirementId].filter(Boolean) as string[]);
    const focusedWorkerIds = new Set([focusWorkerId, edgeWorkerId].filter(Boolean) as string[]);
    const workerAssignedRequirementIds = (workerId: string) =>
      new Set(
        data.graph_edges
          .filter((edge) => edge.status === "assigned" && edge.worker_id === workerId)
          .map((edge) => edge.requirement_id),
      );
    const requirements = focusedRequirementIds.size
      ? baseRequirements.filter((req) => focusedRequirementIds.has(req.requirement_id))
      : focusWorkerId
        ? (() => {
            const ids = workerAssignedRequirementIds(focusWorkerId);
            return data.coverage
              .filter((req) => ids.has(req.requirement_id))
              .filter((req) => roleFilter === "All" || req.role === roleFilter);
          })()
        : baseRequirements;

    const requirementIds = new Set(requirements.map((req) => req.requirement_id));
    const assignedEdges = data.graph_edges.filter((edge) => edge.status === "assigned" && requirementIds.has(edge.requirement_id));
    const workerIds = new Set<string>(focusedWorkerIds.size ? focusedWorkerIds : assignedEdges.map((edge) => edge.worker_id));

    const workers = data.workers
      .filter((worker) => workerIds.has(worker.worker_id))
      .filter((worker) => roleFilter === "All" || worker.role === roleFilter)
      .filter((worker) => !lowerSearch || worker.worker_name.toLowerCase().includes(lowerSearch) || worker.worker_id.toLowerCase().includes(lowerSearch));
    const visibleWorkerIds = new Set(workers.map((worker) => worker.worker_id));

    const nodes: ElementDefinition[] = [
      ...requirements.map((req) => ({
        data: {
          id: `req:${req.requirement_id}`,
          kind: "requirement",
          label: `${formatShift(req.date, req.shift)}\n${req.role} · ${req.assigned_workers}/${req.required_workers}`,
          coverage: Number(req.coverage_pct),
        },
      })),
      ...workers.map((worker) => ({
        data: {
          id: `worker:${worker.worker_id}`,
          kind: "worker",
          label: worker.worker_name,
          role: worker.role,
        },
      })),
    ];
    const edges: ElementDefinition[] = data.graph_edges
      .filter((edge) => edge.status === "assigned" && requirementIds.has(edge.requirement_id) && visibleWorkerIds.has(edge.worker_id))
      .map((edge) => ({
        data: {
          id: `edge:${edge.requirement_id}:${edge.worker_id}:${edge.status}`,
          source: `req:${edge.requirement_id}`,
          target: `worker:${edge.worker_id}`,
          kind: "assignment",
          status: edge.status,
        },
      }));
    return [...nodes, ...edges];
  }, [data, roleFilter, search, selectedId, selectedRequirementIds]);

  useEffect(() => {
    if (!containerRef.current) return;
    const cy = cytoscape({
      container: containerRef.current,
      elements,
      style: [
        {
          selector: "node",
          style: {
            label: "data(label)",
            "font-size": 10,
            "font-weight": 600,
            color: "#ffffff",
            "text-outline-width": 1,
            "text-outline-color": "#1e293b",
            "text-valign": "center",
            "text-halign": "center",
            "text-wrap": "wrap",
            "text-max-width": "112px",
          },
        },
        {
          selector: 'node[kind = "requirement"]',
          style: {
            shape: "round-rectangle",
            width: 132,
            height: 54,
            "background-color": "#2563eb",
            "border-width": 2,
            "border-color": "#1d4ed8",
          },
        },
        {
          selector: 'node[kind = "worker"]',
          style: {
            shape: "ellipse",
            width: 86,
            height: 56,
            "background-color": "#16a34a",
            "border-width": 2,
            "border-color": "#15803d",
          },
        },
        {
          selector: "edge",
          style: {
            width: 1,
            "line-color": "#cbd5e1",
            "target-arrow-color": "#cbd5e1",
            "target-arrow-shape": "triangle",
            "curve-style": "bezier",
            opacity: 0.35,
          },
        },
        {
          selector: 'edge[status = "assigned"]',
          style: {
            width: 2.5,
            "line-color": "#2563eb",
            "target-arrow-color": "#2563eb",
            opacity: 0.9,
          },
        },
        {
          selector: ":selected",
          style: {
            "border-width": 5,
            "border-color": "#f59e0b",
            "line-color": "#f59e0b",
            "target-arrow-color": "#f59e0b",
          },
        },
        {
          selector: ".dimmed",
          style: { opacity: 0.12 },
        },
      ],
      layout: { name: "dagre", rankDir: "TB", rankSep: 120, nodeSep: 34, fit: true, padding: 24 } as cytoscape.LayoutOptions,
      minZoom: 0.2,
      maxZoom: 2.2,
    });
    cyRef.current = cy;
    cy.on("tap", (event: EventObject) => {
      if (event.target === cy) onSelect(null, null);
    });
    cy.on("tap", "node, edge", (event: EventObject) => {
      const target = event.target;
      const id = target.id();
      const kind = target.data("kind") as "requirement" | "worker" | "assignment";
      onSelect(id, kind);
    });
    return () => {
      cy.destroy();
      cyRef.current = null;
    };
  }, []);

  useEffect(() => {
    const cy = cyRef.current;
    if (!cy) return;
    cy.batch(() => {
      cy.elements().remove();
      cy.add(elements);
    });
    cy.layout({ name: "dagre", rankDir: "TB", rankSep: 120, nodeSep: 34, fit: true, padding: 24 } as cytoscape.LayoutOptions).run();
  }, [elements]);

  useEffect(() => {
    const cy = cyRef.current;
    if (!cy) return;
    cy.elements().unselect();
    if (!selectedId) return;
    const selected = cy.getElementById(selectedId);
    if (!selected || selected.empty()) return;
    selected.select();
  }, [selectedId]);

  return <div ref={containerRef} className="h-[540px] w-full rounded-2xl bg-slate-50" />;
}
