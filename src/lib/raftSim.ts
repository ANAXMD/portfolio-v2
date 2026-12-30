export type NodeID = number;

export const Role = {
  Follower: 0,
  PreCandidate: 1,
  Candidate: 2,
  Leader: 3,
} as const;
export type Role = (typeof Role)[keyof typeof Role];

export const ROLE_LABELS: Record<Role, string> = {
  [Role.Follower]: 'Follower',
  [Role.PreCandidate]: 'PreCandidate',
  [Role.Candidate]: 'Candidate',
  [Role.Leader]: 'Leader',
};

export type Cut = [NodeID, NodeID];

export interface InflightMsg {
  id: number;
  from: NodeID;
  to: NodeID;
  type: string;
  term: number;
  sendTime: number;
}

export interface NodeState {
  id: NodeID;
  role: Role;
  term: number;
  commit: number;
  last: number;
  up: boolean;
}

export interface ClusterState {
  time: number;
  nodes: Record<NodeID, NodeState>;
  inflight: Record<number, InflightMsg>;
  cuts: Cut[];
  lastDropWhy: string | null;
}

export interface SimEvent {
  t: number;
  ev: 'send' | 'deliver' | 'drop' | 'node' | 'log' | 'fault' | 'propose' | 'net' | 'violation';
  id?: number;
  from?: NodeID;
  to?: NodeID;
  type?: string;
  term?: number;
  why?: string;
  role?: Role;
  commit?: number;
  last?: number;
  up?: boolean;
  cuts?: Cut[];
}

export type SimCommand =
  | { kind: 'crash' | 'restart'; node: NodeID }
  | { kind: 'partition'; groups: NodeID[][] }
  | { kind: 'heal' };

export interface RaftSimAPI {
  start: (seed: number, onEvent: (evJSON: string) => void, optionsJSON?: string) => void;
  sendCommand: (cmdJSON: string) => string;
  exportSession: () => string;
  replay: (sessionJSON: string, onEvent: (evJSON: string) => void) => string;
  setSpeed: (virtualSecondsPerWallSecond: number) => void;
}

declare global {
  interface Window {
    RaftSim?: RaftSimAPI;
    Go?: new () => {
      importObject: WebAssembly.Imports;
      run: (instance: WebAssembly.Instance) => Promise<void>;
    };
  }
}

export const NODE_IDS: NodeID[] = [1, 2, 3, 4, 5];

export function createInitialClusterState(): ClusterState {
  const nodes: Record<NodeID, NodeState> = {};
  for (const id of NODE_IDS) {
    nodes[id] = {
      id,
      role: Role.Follower,
      term: 0,
      commit: 0,
      last: 0,
      up: false,
    };
  }
  return {
    time: 0,
    nodes,
    inflight: {},
    cuts: [],
    lastDropWhy: null,
  };
}

const NETWORK_FAULTS = new Set(['isolate', 'partition', 'cut', 'heal']);

export function isLinkCut(cuts: readonly Cut[], a: NodeID, b: NodeID): boolean {
  return cuts.some(([x, y]) => (x === a && y === b) || (x === b && y === a));
}

export function reduceEvent(state: ClusterState, event: SimEvent): ClusterState {
  const nextNodes: Record<NodeID, NodeState> = { ...state.nodes };
  const nextInflight: Record<number, InflightMsg> = { ...state.inflight };
  let nextCuts = state.cuts;
  let lastDropWhy = state.lastDropWhy;

  switch (event.ev) {
    case 'send': {
      if (event.id != null && event.from != null && event.to != null) {
        nextInflight[event.id] = {
          id: event.id,
          from: event.from,
          to: event.to,
          type: event.type ?? '',
          term: event.term ?? 0,
          sendTime: event.t,
        };
      }
      break;
    }
    case 'deliver': {
      if (event.id != null) {
        delete nextInflight[event.id];
      }
      break;
    }
    case 'drop': {
      if (event.id != null) {
        delete nextInflight[event.id];
      }
      lastDropWhy = event.why ?? 'dropped';
      break;
    }
    case 'node': {
      if (event.from != null) {
        nextNodes[event.from] = {
          id: event.from,
          role: event.role ?? Role.Follower,
          term: event.term ?? 0,
          commit: event.commit ?? 0,
          last: event.last ?? 0,
          up: event.up ?? false,
        };
      }
      break;
    }
    case 'fault': {
      if (event.from != null && nextNodes[event.from]) {
        if (event.why === 'crash') {
          nextNodes[event.from] = { ...nextNodes[event.from], up: false };
        } else if (event.why === 'restart') {
          nextNodes[event.from] = { ...nextNodes[event.from], up: true };
        }
      }
      if (event.why && NETWORK_FAULTS.has(event.why)) {
        nextCuts = event.cuts ?? [];
      }
      break;
    }
  }

  return {
    time: event.t ?? state.time,
    nodes: nextNodes,
    inflight: nextInflight,
    cuts: nextCuts,
    lastDropWhy,
  };
}

function loadScript(src: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const existing = document.querySelector(`script[src="${src}"]`);
    if (existing) {
      resolve();
      return;
    }
    const script = document.createElement('script');
    script.src = src;
    script.onload = () => resolve();
    script.onerror = () => reject(new Error(`Failed to load ${src}`));
    document.head.appendChild(script);
  });
}

export async function loadRaftWasm(): Promise<RaftSimAPI> {
  if (window.RaftSim) return window.RaftSim;
  if (typeof WebAssembly !== 'object') {
    throw new Error('WebAssembly is not supported in this browser.');
  }

  const base = import.meta.env.BASE_URL.replace(/\/$/, '');
  await loadScript(`${base}/wasm_exec.js`);
  if (!window.Go) {
    throw new Error('Go WebAssembly runtime did not initialize.');
  }

  const go = new window.Go();
  let result: WebAssembly.WebAssemblyInstantiatedSource;
  if (WebAssembly.instantiateStreaming) {
    try {
      result = await WebAssembly.instantiateStreaming(fetch(`${base}/sim.wasm`), go.importObject);
    } catch {
      const bytes = await (await fetch(`${base}/sim.wasm`)).arrayBuffer();
      result = await WebAssembly.instantiate(bytes, go.importObject);
    }
  } else {
    const bytes = await (await fetch(`${base}/sim.wasm`)).arrayBuffer();
    result = await WebAssembly.instantiate(bytes, go.importObject);
  }

  void go.run(result.instance);

  const deadline = Date.now() + 8000;
  while (!window.RaftSim) {
    if (Date.now() > deadline) {
      throw new Error('Timed out waiting for RaftSim WebAssembly bridge.');
    }
    await new Promise((r) => setTimeout(r, 40));
  }
  return window.RaftSim;
}
