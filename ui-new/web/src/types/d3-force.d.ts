// Local declarations for d3-force (the package ships no
// types). Only the surface lib/domainGraph.ts uses is declared.
declare module "d3-force" {
  export interface SimulationNodeDatum {
    index?: number;
    x?: number;
    y?: number;
    vx?: number;
    vy?: number;
  }

  export interface SimulationLinkDatum<Node extends SimulationNodeDatum> {
    index?: number;
    source: Node | number | string;
    target: Node | number | string;
  }

  export interface Force<
    Node extends SimulationNodeDatum,
    Link extends SimulationLinkDatum<Node> = SimulationLinkDatum<Node>,
  > {
    (alpha: number): void;
    initialize?: (nodes: Node[], random: () => number) => void;
  }

  export interface Simulation<
    Node extends SimulationNodeDatum,
    Link extends SimulationLinkDatum<Node> = SimulationLinkDatum<Node>,
  > {
    nodes: (nodes?: Node[]) => Simulation<Node, Link>;
    force: (
      name: string,
      force: Force<Node, Link> | null,
    ) => Simulation<Node, Link>;
    stop: () => Simulation<Node, Link>;
    tick: (iterations?: number) => Simulation<Node, Link>;
    randomSource: (random: () => number) => Simulation<Node, Link>;
  }

  export interface LinkForce<
    Node extends SimulationNodeDatum,
    Link extends SimulationLinkDatum<Node> = SimulationLinkDatum<Node>,
  > extends Force<Node, Link> {
    distance: (
      distance: number | ((link: Link, index: number) => number),
    ) => LinkForce<Node, Link>;
    strength: (
      strength: number | ((link: Link, index: number) => number),
    ) => LinkForce<Node, Link>;
  }

  export interface ManyBodyForce<
    Node extends SimulationNodeDatum,
  > extends Force<Node> {
    strength: (
      strength: number | ((node: Node, index: number) => number),
    ) => ManyBodyForce<Node>;
  }

  export interface CollideForce<
    Node extends SimulationNodeDatum,
  > extends Force<Node> {
    radius: (
      radius: number | ((node: Node, index: number) => number),
    ) => CollideForce<Node>;
    iterations: (iterations: number) => CollideForce<Node>;
  }

  export interface RadialForce<
    Node extends SimulationNodeDatum,
  > extends Force<Node> {
    radius: (
      radius: number | ((node: Node, index: number) => number),
    ) => RadialForce<Node>;
    strength: (
      strength: number | ((node: Node, index: number) => number),
    ) => RadialForce<Node>;
  }

  export function forceSimulation<
    Node extends SimulationNodeDatum,
    Link extends SimulationLinkDatum<Node> = SimulationLinkDatum<Node>,
  >(nodes?: Node[]): Simulation<Node, Link>;

  export function forceLink<
    Node extends SimulationNodeDatum,
    Link extends SimulationLinkDatum<Node> = SimulationLinkDatum<Node>,
  >(links?: Link[]): LinkForce<Node, Link>;

  export function forceManyBody<
    Node extends SimulationNodeDatum,
  >(): ManyBodyForce<Node>;

  export function forceCollide<
    Node extends SimulationNodeDatum,
  >(): CollideForce<Node>;

  export function forceRadial<Node extends SimulationNodeDatum>(
    radius: number | ((node: Node, index: number) => number),
    x?: number,
    y?: number,
  ): RadialForce<Node>;
}
