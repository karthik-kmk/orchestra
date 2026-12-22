import {
  ReactFlow,
  Controls,
  Background,
  Handle,
  Position,
  MarkerType,
  type Node,
  type NodeProps,
  type ReactFlowInstance,
} from "@xyflow/react";
import { useState, useRef, useEffect } from "react";
import { Box, GitFork, Waypoints } from "lucide-react";
import { type S, type Obj } from "../lib/api";
import { dict } from "../lib/schema";
import { Badge } from "./ui";
type Step = Node<{ step: S["Node"]; status?: string }, "step">;
function TaskNode({ data: { step, status } }: NodeProps<Step>) {
  return (
    <div className={"step " + status}>
      <Handle type="target" position={Position.Left} />
      <div className="row tight">
        <span className="cube">{step.condition ? <GitFork /> : <Box />}</span>
        <div>
          <strong>{step.id}</strong>
          <small>
            {step.type} · v{step.task_version}
          </small>
        </div>
      </div>
      {status && <Badge value={status} />}
      <Handle type="source" position={Position.Right} />
    </div>
  );
}
const types = { step: TaskNode };
export function arrange(tasks: S["Node"][]) {
  const levels = new Map<string, number>(),
    rows = new Map<number, number>();
  for (let i = 0; i < tasks.length; i++) {
    const before = levels.size;
    for (const t of tasks) {
      const deps = t.depends_on || [];
      if (deps.every((id) => levels.has(id)))
        levels.set(t.id, Math.max(0, ...deps.map((id) => levels.get(id)! + 1)));
    }
    if (before === levels.size) break;
  }
  return Object.fromEntries(
    tasks.map((t) => {
      const level = levels.get(t.id) || 0,
        index = rows.get(level) || 0;
      rows.set(level, index + 1);
      return [t.id, { x: level * 282, y: index * 148 }];
    }),
  );
}
export function Graph({
  graph,
  layout,
  select,
  selected,
  status = {},
  move,
  link,
  drop,
}: {
  graph: S["Graph"];
  layout: Obj;
  select: (id: string) => void;
  selected: string;
  status?: Record<string, string>;
  move?: (v: Obj) => void;
  link?: (source: string, target: string) => void;
  drop?: (id: string, x: number, y: number) => void;
}) {
  const flow = useRef<ReactFlowInstance<Step> | null>(null),
    [positions, set] = useState<Record<string, S["Position"]>>({});
  const defaults = arrange(graph.tasks);
  const nodes: Step[] = graph.tasks.map((step) => {
    const p = dict(layout[step.id]);
    return {
      id: step.id,
      type: "step",
      selected: step.id === selected,
      data: { step, status: status[step.id] },
      position:
        positions[step.id] ??
        (typeof p.x === "number" && typeof p.y === "number"
          ? { x: p.x, y: p.y }
          : defaults[step.id]),
    };
  });
  const edges = graph.tasks.flatMap((n) =>
    (n.depends_on || []).map((source) => {
      const conditional = graph.edges?.some(
        (e) => e.from === source && e.to === n.id,
      );
      return {
        source,
        target: n.id,
        id: JSON.stringify([source, n.id]),
        markerEnd: { type: MarkerType.ArrowClosed, color: "#8895d8" },
        style: {
          stroke: "#8895d8",
          strokeWidth: 1.8,
          strokeDasharray: conditional ? "6 4" : undefined,
        },
        label: conditional ? "if" : undefined,
      };
    }),
  );
  useEffect(() => {
    const id = setTimeout(
      () => void flow.current?.fitView({ padding: "6%", maxZoom: 1 }),
      90,
    );
    return () => clearTimeout(id);
  }, [graph.tasks.length]);
  return (
    <div
      className="canvas"
      onDragOver={(e) => e.preventDefault()}
      onDrop={(e) => {
        e.preventDefault();
        const p = flow.current?.screenToFlowPosition({
          x: e.clientX,
          y: e.clientY,
        });
        if (p) drop?.(e.dataTransfer.getData("task"), p.x, p.y);
      }}
    >
      <ReactFlow<Step>
        nodes={nodes}
        edges={edges}
        nodeTypes={types}
        fitView
        fitViewOptions={{ maxZoom: 1, padding: "6%" }}
        minZoom={0.12}
        nodesDraggable={!!move}
        nodesConnectable={!!link}
        onInit={(f) => {
          flow.current = f;
        }}
        onNodeClick={(_, n) => select(n.id)}
        onPaneClick={() => select("")}
        onConnect={(c) => link?.(c.source, c.target)}
        onNodesChange={(changes) => {
          for (const c of changes)
            if (c.type === "position" && c.position)
              set((old) => ({ ...old, [c.id]: c.position! }));
        }}
        onNodeDragStop={(_, n) => {
          move?.({ ...layout, [n.id]: n.position });
          set({});
        }}
        deleteKeyCode={null}
      >
        <Background gap={20} size={1.2} color="var(--dots)" />
        <Controls showInteractive={false} />
      </ReactFlow>
      {!!nodes.length && (
        <details className="task-outline">
          <summary>Task list ({nodes.length})</summary>
          {graph.tasks.map((t) => (
            <button
              key={t.id}
              aria-pressed={selected === t.id}
              onClick={() => select(t.id)}
            >
              {t.id}
              {status[t.id] && <Badge value={status[t.id]} />}
              <small>
                {t.depends_on?.length
                  ? "After " + t.depends_on.join(", ")
                  : "Entry task"}
              </small>
            </button>
          ))}
        </details>
      )}
      {!nodes.length && (
        <div className="placeholder">
          <Waypoints />
          <h2>{move ? "Build your first connection" : "No tasks yet"}</h2>
          {move
            ? "Choose a task from the library to begin."
            : "Waiting for a graph."}
        </div>
      )}
    </div>
  );
}
